//! Deterministic recall/planner benchmark helper for `axion-search`.

use std::collections::{BTreeMap, BTreeSet};

use axion_schema::Value;
use axion_search::{
    DistanceMetric, Document, Filter, HnswConfig, HnswIndex, IvfConfig, Quantization,
    SearchIndex, SearchIndexConfig, SearchQuery, VectorIndex,
};

fn lcg(state: &mut u64) -> f32 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let bits = (*state >> 40) as u32;
    (bits as f32 / (1u32 << 24) as f32) - 0.5
}

fn dataset(n: usize, dims: usize, clusters: usize) -> Vec<Document> {
    let mut state = 0x51a7_0000_1234_5678u64;
    let mut docs = Vec::new();
    for i in 0..n {
        let cluster = i % clusters;
        let mut vector = vec![0.0f32; dims];
        for (d, v) in vector.iter_mut().enumerate() {
            let center = if d % clusters == cluster { 8.0 } else { 0.0 };
            *v = center + lcg(&mut state);
        }
        let id = format!("doc-{i:04}");
        docs.push(
            Document::new(&id)
                .with_vector(vector)
                .with_text(if i % 7 == 0 {
                    "quick brown fox searchable benchmark text"
                } else {
                    "ordinary benchmark document"
                })
                .with_attribute("bucket", Value::Int((i / 25) as i64)),
        );
    }
    docs
}

fn main() {
    let n = 300;
    let dims = 16;
    let docs = dataset(n, dims, 4);
    let maps: BTreeMap<String, Document> = docs
        .iter()
        .map(|d| (d.id.clone(), d.clone()))
        .collect();
    let exact = VectorIndex::build(&maps, DistanceMetric::Cosine, &IvfConfig::default()).unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let queries: Vec<Vec<f32>> = (0..10)
        .map(|q| {
            let cluster = q % 4;
            (0..dims)
                .map(|d| {
                    let center = if d % 4 == cluster { 8.0 } else { 0.0 };
                    center + lcg(&mut state) * 2.0
                })
                .collect()
        })
        .collect();

    println!("dataset: n={n} dims={dims} clusters=4 queries={}", queries.len());
    for (label, quantization) in [
        ("exact-flat", None),
        ("hnsw-none", Some(Quantization::None)),
        ("hnsw-sq8", Some(Quantization::Sq8)),
        ("hnsw-binary", Some(Quantization::Binary)),
    ] {
        let k = 5;
        if quantization.is_none() {
            let mut baseline = 0usize;
            for query in &queries {
                baseline += exact.search(query, k, None).unwrap().len();
            }
            println!("{label}: brute-force baseline hits={baseline}");
            continue;
        }
        let config = HnswConfig {
            m: 8,
            ef_construction: 64,
            ef_search: 64,
            quantization: quantization.unwrap(),
        };
        let index = HnswIndex::build(&maps, DistanceMetric::Cosine, &config).unwrap();
        let mut found = 0usize;
        let mut total = 0usize;
        for query in &queries {
            let expected: BTreeSet<String> = exact
                .search(query, k, None)
                .unwrap()
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            for (id, _) in index.search(query, k, None).unwrap() {
                if expected.contains(&id) {
                    found += 1;
                }
            }
            total += k;
        }
        println!("{label}: recall@{k}={:.3}", found as f64 / total as f64);
    }

    let mut index = SearchIndex::new(SearchIndexConfig {
        metric: DistanceMetric::Cosine,
        ..SearchIndexConfig::default()
    })
    .unwrap();
    for doc in docs {
        index.upsert(doc).unwrap();
    }
    let narrow = Filter::eq("bucket", Value::Int(0));
    let broad = Filter::ne("bucket", Value::Int(0));
    for (label, filter) in [("narrow", narrow), ("broad", broad)] {
        let query = SearchQuery::new()
            .by_vector(vec![8.0; dims])
            .by_text("quick fox")
            .filter(filter)
            .limit(5);
        let plan = index.explain_query(&query).unwrap();
        let hits = index.search(&query).unwrap();
        println!(
            "{label} filter: strategy={:?} matches={}/{} oversample={} hits={}",
            plan.strategy,
            plan.filter_matches,
            plan.total_docs,
            plan.oversample,
            hits.len()
        );
    }
}
