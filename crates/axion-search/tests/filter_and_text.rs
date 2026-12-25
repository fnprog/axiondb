use std::collections::{BTreeMap, BTreeSet};

use axion_schema::Value;
use axion_search::{
    Bm25Index, Bm25Params, BitmapFilterIndex, Bitset, DistanceMetric, Document, Filter,
    HnswConfig, HybridMethod, SearchError, SearchIndex, SearchIndexConfig, SearchQuery,
    TextQuery, VectorIndex,
};

#[test]
fn bitset_set_operations_are_bounded_and_deterministic() {
    let mut a = Bitset::new(70);
    let mut b = Bitset::new(70);
    for i in [0usize, 2, 63, 64, 69] {
        a.set(i);
    }
    for i in [1usize, 2, 64, 68, 69] {
        b.set(i);
    }
    a.set(100);
    a.clear(63);
    assert_eq!(a.count(), 4);
    assert!(a.contains(64));
    assert!(!a.contains(63));
    assert!(!a.contains(100));
    assert_eq!(a.iter().collect::<Vec<_>>(), vec![0, 2, 64, 69]);

    let union = a.union(&b);
    assert_eq!(union.iter().collect::<Vec<_>>(), vec![0, 1, 2, 64, 68, 69]);
    let inter = a.intersect(&b);
    assert_eq!(inter.iter().collect::<Vec<_>>(), vec![2, 64, 69]);
    let diff = union.difference(&inter);
    assert_eq!(diff.iter().collect::<Vec<_>>(), vec![0, 1, 68]);
    let comp = a.complement();
    assert_eq!(comp.count(), 66);
    assert!(!comp.contains(64));
    assert!(comp.contains(63));
    assert!(inter.is_subset_of(&a));
    assert!(!a.is_subset_of(&b));

    let all = Bitset::all(70);
    assert_eq!(all.count(), 70);
    assert_eq!(all.iter().last(), Some(69));
}

fn filter_docs() -> BTreeMap<String, Document> {
    let mut docs = BTreeMap::new();
    for i in 0..12 {
        let mut doc = Document::new(format!("d{i:02}"))
            .with_attribute("price", Value::Int((i % 6) as i64 * 10))
            .with_attribute("score", Value::Float((i as f64) * 0.5))
            .with_attribute(
                "lang",
                Value::Text(if i % 2 == 0 { "en" } else { "fr" }.to_string()),
            );
        if i % 4 != 3 {
            doc.attributes.insert("tag".to_string(), Value::Bool(true));
        }
        docs.insert(doc.id.clone(), doc);
    }
    docs
}

#[test]
fn bitmap_filter_index_matches_brute_force_filters() {
    let docs = filter_docs();
    let index = BitmapFilterIndex::build(&docs);
    assert_eq!(index.len(), 12);
    assert_eq!(index.doc_ids().len(), 12);
    assert_eq!(index.id_position("d03"), Some(3));

    let filters = vec![
        Filter::eq("lang", Value::Text("en".to_string())),
        Filter::ne("lang", Value::Text("en".to_string())),
        Filter::lt("price", Value::Int(20)),
        Filter::le("price", Value::Int(20)),
        Filter::gt("price", Value::Int(20)),
        Filter::ge("price", Value::Int(20)),
        Filter::eq("price", Value::Float(20.0)),
        Filter::in_list(
            "price",
            vec![Value::Int(0), Value::Int(30), Value::Int(99)],
        ),
        Filter::and(vec![
            Filter::eq("lang", Value::Text("en".to_string())),
            Filter::ge("price", Value::Int(20)),
            Filter::lt("price", Value::Int(50)),
        ]),
        Filter::or(vec![
            Filter::eq("price", Value::Int(0)),
            Filter::eq("price", Value::Int(50)),
            Filter::eq("tag", Value::Bool(true)),
        ]),
        Filter::not(Filter::eq("tag", Value::Bool(true))),
        Filter::not(Filter::and(vec![
            Filter::eq("lang", Value::Text("fr".to_string())),
            Filter::gt("score", Value::Float(3.0)),
        ])),
        Filter::and(vec![]),
        Filter::or(vec![]),
        Filter::eq("missing", Value::Int(1)),
        Filter::ne("missing", Value::Int(1)),
        Filter::not(Filter::eq("missing", Value::Int(1))),
    ];

    for filter in filters {
        let expected: Vec<String> = docs
            .iter()
            .filter(|(_, doc)| filter.matches(doc))
            .map(|(id, _)| id.clone())
            .collect();
        let bits = index.evaluate(&filter);
        let got: Vec<String> = bits
            .iter()
            .map(|pos| index.doc_ids()[pos].clone())
            .collect();
        assert_eq!(got, expected, "filter mismatch for {filter:?}");
        assert_eq!(index.matching_ids(&filter), expected);
        assert_eq!(bits.count(), expected.len());
    }
}

fn planner_docs() -> BTreeMap<String, Document> {
    let mut docs = BTreeMap::new();
    for i in 0..100usize {
        let eligible = i < 90;
        let doc = Document::new(format!("doc-{i:03}"))
            .with_vector(vec![1.0, i as f32 * 0.1])
            .with_text(if i % 3 == 0 {
                "vector searchable text"
            } else {
                "other words"
            })
            .with_attribute("eligible", Value::Bool(eligible))
            .with_attribute("group", Value::Int((i / 10) as i64));
        docs.insert(doc.id.clone(), doc);
    }
    docs
}

fn planner_index() -> SearchIndex {
    let config = SearchIndexConfig {
        metric: DistanceMetric::Dot,
        ..SearchIndexConfig::default()
    };
    let mut index = SearchIndex::new(config).unwrap();
    for (_, doc) in planner_docs() {
        index.upsert(doc).unwrap();
    }
    index
}

#[test]
fn filter_planner_selects_filter_first_for_selective_filters() {
    let mut index = planner_index();
    let filter = Filter::eq("group", Value::Int(0));
    let query = SearchQuery::new()
        .by_vector(vec![0.0, 1.0])
        .filter(filter.clone())
        .limit(3);

    let plan = index.explain_query(&query).unwrap();
    assert_eq!(plan.filter_matches, 10);
    assert_eq!(plan.total_docs, 100);
    assert!(matches!(plan.strategy, axion_search::QueryStrategy::FilterFirst));
    assert_eq!(plan.oversample, 1);
    assert!(!plan.fallback);

    let (hits, executed) = index.search_with_plan(&query).unwrap();
    assert_eq!(executed, plan);
    assert_eq!(
        hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["doc-009", "doc-008", "doc-007"]
    );
    assert!(hits.iter().all(|h| index.document(&h.id).unwrap().attributes
        .get("group")
        == Some(&Value::Int(0))));

    // Compare against a brute-force exact search on the filtered subset.
    let subset: BTreeMap<String, Document> = planner_docs()
        .into_iter()
        .filter(|(_, doc)| filter.matches(doc))
        .collect();
    let exact = VectorIndex::build(&subset, DistanceMetric::Dot, &Default::default()).unwrap();
    let expected = exact.search(&[0.0, 1.0], 3, None).unwrap();
    for (hit, (id, score)) in hits.iter().zip(expected) {
        assert_eq!(hit.id, id);
        assert!((hit.score - score).abs() < 1e-6);
    }

    let filter_index = index.filter_index().unwrap();
    assert_eq!(filter_index.matching_ids(&filter).len(), 10);
}

#[test]
fn filter_planner_uses_search_first_and_falls_back_when_needed() {
    let mut index = planner_index();
    let filter = Filter::eq("eligible", Value::Bool(true));
    let query = SearchQuery::new()
        .by_vector(vec![0.0, 1.0])
        .filter(filter.clone())
        .limit(2);

    let plan = index.explain_query(&query).unwrap();
    assert_eq!(plan.filter_matches, 90);
    assert_eq!(plan.total_docs, 100);
    assert!(matches!(plan.strategy, axion_search::QueryStrategy::SearchFirst));
    assert_eq!(plan.oversample, 4);

    // The top unfiltered candidates are all ineligible; search-first overfetch still
    // yields nothing, so the planner falls back to the bitmap filter-first path.
    let (hits, executed) = index.search_with_plan(&query).unwrap();
    assert!(executed.fallback);
    assert_eq!(
        hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["doc-089", "doc-088"]
    );
    assert!(hits.iter().all(|h| {
        index
            .document(&h.id)
            .unwrap()
            .attributes
            .get("eligible")
            == Some(&Value::Bool(true))
    }));

    // A broad filter where over-fetched results survive does not need fallback.
    let broad = Filter::ge("group", Value::Int(1));
    let query = SearchQuery::new()
        .by_vector(vec![0.0, 1.0])
        .filter(broad)
        .limit(3);
    let plan = index.explain_query(&query).unwrap();
    assert!(matches!(plan.strategy, axion_search::QueryStrategy::SearchFirst));
    let (hits, executed) = index.search_with_plan(&query).unwrap();
    assert!(!executed.fallback);
    assert_eq!(
        hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["doc-099", "doc-098", "doc-097"]
    );
}

#[test]
fn lazy_maintenance_updates_filter_index_and_text_queries() {
    let mut index = SearchIndex::default();
    index
        .upsert(
            Document::new("a")
                .with_text("alpha beta")
                .with_vector(vec![1.0, 0.0])
                .with_attribute("lang", Value::Text("en".to_string())),
        )
        .unwrap();
    index
        .upsert(
            Document::new("b")
                .with_text("beta gamma")
                .with_vector(vec![0.0, 1.0])
                .with_attribute("lang", Value::Text("fr".to_string())),
        )
        .unwrap();
    let hits = index
        .search(
            &SearchQuery::new()
                .by_text("beta")
                .filter(Filter::eq("lang", Value::Text("fr".to_string())))
                .limit(10),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "b");

    index.delete("b");
    assert!(index
        .search(
            &SearchQuery::new()
                .by_text("beta")
                .filter(Filter::eq("lang", Value::Text("fr".to_string())))
                .limit(10),
        )
        .unwrap()
        .is_empty());
    index
        .upsert(
            Document::new("c")
                .with_text("delta")
                .with_attribute("lang", Value::Text("en".to_string())),
        )
        .unwrap();
    let hits = index
        .search(
            &SearchQuery::new()
                .by_text("delta")
                .filter(Filter::eq("lang", Value::Text("en".to_string())))
                .limit(10),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "c");
}

fn text_docs() -> BTreeMap<String, Document> {
    let mut docs = BTreeMap::new();
    let entries = [
        ("d1", "quick brown fox jumps over the lazy dog", "en"),
        ("d2", "quick brown fox", "en"),
        ("d3", "brown quick fox", "fr"),
        ("d4", "quick fox brown", "en"),
        ("d5", "quickbrown beta", "en"),
        ("d6", "café au lait", "fr"),
        ("q", "quick", "en"),
        ("f", "fox", "en"),
    ];
    for (id, text, lang) in entries {
        docs.insert(
            id.to_string(),
            Document::new(id)
                .with_text(text)
                .with_attribute("lang", Value::Text(lang.to_string())),
        );
    }
    docs
}

#[test]
fn advanced_text_phrase_prefix_substring_and_boosts() {
    let docs = text_docs();
    let bm25 = Bm25Index::build(&docs, Bm25Params::default());

    let phrase = bm25
        .search_advanced(&TextQuery::new("").phrase("quick brown"), None)
        .unwrap();
    let phrase_ids: Vec<&str> = phrase.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(phrase_ids, vec!["d1", "d2"]);

    let phrase_boosted = bm25
        .search_advanced(
            &TextQuery::new("")
                .phrase("quick brown")
                .phrase_boost(3.0),
            None,
        )
        .unwrap();
    assert!(phrase_boosted[0].1 > phrase[0].1 * 2.5);

    let prefix = bm25
        .search_advanced(&TextQuery::new("").prefix("qui"), None)
        .unwrap();
    let prefix_ids: BTreeSet<&str> = prefix.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(
        prefix_ids,
        BTreeSet::from(["d1", "d2", "d3", "d4", "d5", "q"])
    );

    let substring = bm25
        .search_advanced(&TextQuery::new("").substring("brown f"), None)
        .unwrap();
    let sub_ids: Vec<&str> = substring.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(sub_ids, vec!["d1", "d2"]);

    // Unicode substring through the trigram path.
    let unicode = bm25
        .search_advanced(&TextQuery::new("").substring("afé"), None)
        .unwrap();
    assert_eq!(
        unicode.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
        vec!["d6"]
    );
    // Short needle (<3 chars) also works.
    let short = bm25
        .search_advanced(&TextQuery::new("").substring("ai"), None)
        .unwrap();
    assert_eq!(short.len(), 1);
    assert_eq!(short[0].0, "d6");

    let base_q = bm25
        .search_advanced(&TextQuery::new("quick fox"), None)
        .unwrap();
    let boosted_q = bm25
        .search_advanced(
            &TextQuery::new("quick fox").boost_term("quick", 4.0),
            None,
        )
        .unwrap();
    let score = |results: &[(String, f64)], id: &str| {
        results.iter().find(|(d, _)| d == id).unwrap().1
    };
    assert!((score(&boosted_q, "q") - score(&base_q, "q") * 4.0).abs() < 1e-6);

    let require_all = bm25
        .search_advanced(
            &TextQuery::new("quick fox").require_all(true),
            None,
        )
        .unwrap();
    let all_ids: BTreeSet<&str> = require_all
        .iter()
        .map(|(id, _)| id.as_str())
        .collect();
    assert_eq!(all_ids, BTreeSet::from(["d1", "d2", "d3", "d4"]));

    let filtered = bm25
        .search_advanced(
            &TextQuery::new("").prefix("qui"),
            Some(&|id| id != "d5" && id != "d2"),
        )
        .unwrap();
    assert!(filtered
        .iter()
        .all(|(id, _)| id != "d5" && id != "d2"));
    assert!(filtered.iter().any(|(id, _)| id == "d1"));
}

#[test]
fn search_index_advanced_text_filters_and_error_paths() {
    let mut index = SearchIndex::default();
    for (_, doc) in text_docs() {
        index.upsert(doc).unwrap();
    }
    let hits = index
        .search_text_advanced(
            &TextQuery::new("").prefix("qui"),
            Some(&Filter::eq("lang", Value::Text("en".to_string()))),
            10,
        )
        .unwrap();
    let ids: BTreeSet<&str> = hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(ids, BTreeSet::from(["d1", "d2", "d4", "d5", "q"]));
    assert!(hits.iter().all(|h| h.text_score.is_some_and(|s| s > 0.0)));

    let hits = index
        .search_text_advanced(
            &TextQuery::new("").phrase("quick brown").require_all(true),
            Some(&Filter::eq("lang", Value::Text("fr".to_string()))),
            10,
        )
        .unwrap();
    assert!(hits.is_empty());
    assert!(index
        .search_text_advanced(&TextQuery::new("quick"), None, 0)
        .unwrap()
        .is_empty());

    for bad in [
        TextQuery::new("x").boost_term("x", f64::NAN),
        TextQuery::new("x").boost_term("x", -1.0),
        TextQuery::new("x").phrase_boost(f64::INFINITY),
        TextQuery::new("x").prefix_boost(-0.1),
        TextQuery::new("x").substring_boost(-0.1),
        TextQuery::new("x").phrase("!!!"),
        TextQuery::new("x").prefix("   "),
        TextQuery::new("x").substring(""),
    ] {
        assert!(matches!(
            index.search_text_advanced(&bad, None, 5),
            Err(SearchError::InvalidQuery(_))
        ));
    }
}

#[test]
fn hybrid_with_hnsw_and_filters_only_returns_matching_docs() {
    let config = SearchIndexConfig {
        metric: DistanceMetric::Cosine,
        ..SearchIndexConfig::default()
    };
    let hnsw = HnswConfig {
        m: 8,
        ef_construction: 64,
        ef_search: 64,
        quantization: axion_search::Quantization::None,
    };
    let mut index = SearchIndex::with_hnsw(config, hnsw).unwrap();
    for i in 0..30 {
        let doc = Document::new(format!("h{i:02}"))
            .with_vector(vec![1.0, i as f32 * 0.05])
            .with_text(if i % 2 == 0 { "shared text alpha" } else { "shared text beta" })
            .with_attribute("even", Value::Bool(i % 2 == 0));
        index.upsert(doc).unwrap();
    }
    for method in [
        HybridMethod::Rrf { k: 60.0 },
        HybridMethod::Weighted {
            vector_weight: 0.5,
            text_weight: 0.5,
        },
    ] {
        let hits = index
            .search(
                &SearchQuery::new()
                    .by_vector(vec![1.0, 1.0])
                    .by_text("shared alpha")
                    .hybrid(method)
                    .filter(Filter::eq("even", Value::Bool(true)))
                    .limit(5),
            )
            .unwrap();
        assert!(!hits.is_empty());
        assert!(hits.len() <= 5);
        assert!(hits.iter().all(|h| {
            index.document(&h.id).unwrap().attributes.get("even") == Some(&Value::Bool(true))
        }));
    }
}


#[test]
fn hybrid_with_broad_filter_fuses_filtered_candidates() {
    // Regression: broad filters previously chose SearchFirst for hybrid queries,
    // fusing unfiltered component ranks and then filtering hits. Fused ranks and
    // weighted normalization must only see candidates that pass the filter.
    let mut index = planner_index();
    let filter = Filter::eq("eligible", Value::Bool(true));
    for method in [
        HybridMethod::Rrf { k: 60.0 },
        HybridMethod::Weighted {
            vector_weight: 0.6,
            text_weight: 0.4,
        },
    ] {
        let query = SearchQuery::new()
            .by_vector(vec![0.0, 1.0])
            .by_text("vector text")
            .hybrid(method.clone())
            .filter(filter.clone())
            .limit(5);
        let plan = index.explain_query(&query).unwrap();
        assert!(
            matches!(plan.strategy, axion_search::QueryStrategy::FilterFirst),
            "hybrid filtered plan must restrict candidates first: {plan:?}"
        );
        let (hits, executed) = index.search_with_plan(&query).unwrap();
        assert!(matches!(executed.strategy, axion_search::QueryStrategy::FilterFirst));
        assert!(!executed.fallback);
        assert_eq!(hits.len(), 5);
        assert!(hits.iter().all(|hit| {
            index.document(&hit.id).unwrap().attributes.get("eligible")
                == Some(&Value::Bool(true))
        }));

        // Compare against fusing component rankings computed on the filtered subset.
        let filtered_docs: BTreeMap<String, Document> = planner_docs()
            .into_iter()
            .filter(|(_, doc)| filter.matches(doc))
            .collect();
        let bm25 = Bm25Index::build(&filtered_docs, Bm25Params::default());
        let mut text_results = bm25.search("vector text", None);
        text_results.truncate(5);
        let exact = VectorIndex::build(
            &filtered_docs,
            DistanceMetric::Dot,
            &Default::default(),
        )
        .unwrap();
        let vec_results = exact.search(&[0.0, 1.0], 5, None).unwrap();
        let mut expected_scores: BTreeMap<String, f64> = BTreeMap::new();
        {
            match &method {
                HybridMethod::Rrf { k } => {
                    for (i, (id, _)) in vec_results.iter().enumerate() {
                        *expected_scores.entry(id.clone()).or_insert(0.0) +=
                            1.0 / (k + (i + 1) as f64);
                    }
                    for (i, (id, _)) in text_results.iter().enumerate() {
                        *expected_scores.entry(id.clone()).or_insert(0.0) +=
                            1.0 / (k + (i + 1) as f64);
                    }
                }
                HybridMethod::Weighted {
                    vector_weight,
                    text_weight,
                } => {
                    let normalize = |rows: &[(String, f64)]| -> BTreeMap<String, f64> {
                        let min = rows.iter().map(|(_, s)| *s).fold(f64::INFINITY, f64::min);
                        let max = rows.iter().map(|(_, s)| *s).fold(f64::NEG_INFINITY, f64::max);
                        let span = max - min;
                        rows.iter()
                            .map(|(id, s)| {
                                (
                                    id.clone(),
                                    if span.abs() <= f64::EPSILON {
                                        1.0
                                    } else {
                                        (s - min) / span
                                    },
                                )
                            })
                            .collect()
                    };
                    let vn = normalize(&vec_results);
                    let tn = normalize(&text_results);
                    for id in vn.keys().chain(tn.keys()) {
                        let score = vector_weight * vn.get(id).copied().unwrap_or(0.0)
                            + text_weight * tn.get(id).copied().unwrap_or(0.0);
                        expected_scores.insert(id.clone(), score);
                    }
                }
            }
        }
        let mut expected: Vec<(String, f64)> = expected_scores.into_iter().collect();
        expected.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        expected.truncate(5);
        assert_eq!(
            hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
            expected.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>()
        );
    }
}
