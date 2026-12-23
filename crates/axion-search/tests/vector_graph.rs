use std::collections::{BTreeMap, BTreeSet};

use axion_hal::crc32c;
use axion_search::{
    DistanceMetric, Document, HnswConfig, HnswIndex, IvfConfig, Quantization, SearchError,
    VectorIndex,
};

fn lcg(state: &mut u64) -> f32 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let bits = (*state >> 40) as u32;
    (bits as f32 / (1u32 << 24) as f32) - 0.5
}

fn dataset(n: usize, dims: usize, clusters: usize) -> BTreeMap<String, Document> {
    let mut state = 0x1234_5678_9abc_def0u64;
    let mut docs = BTreeMap::new();
    for i in 0..n {
        let cluster = i % clusters;
        let mut vector = vec![0.0f32; dims];
        for (d, v) in vector.iter_mut().enumerate() {
            let center = if d % clusters == cluster { 8.0 } else { 0.0 };
            *v = center + lcg(&mut state);
        }
        let id = format!("doc-{i:04}");
        docs.insert(id.clone(), Document::new(id).with_vector(vector));
    }
    docs
}

fn recall_at_k(
    docs: &BTreeMap<String, Document>,
    metric: DistanceMetric,
    queries: &[Vec<f32>],
    k: usize,
    ann: &dyn Fn(&[f32], usize) -> Vec<(String, f64)>,
) -> f64 {
    let exact = VectorIndex::build(docs, metric, &IvfConfig::default()).unwrap();
    let mut total = 0usize;
    let mut found = 0usize;
    for query in queries {
        let expected: BTreeSet<String> = exact
            .search(query, k, None)
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let got = ann(query, k);
        assert_eq!(got.len(), expected.len());
        for (id, _) in got {
            if expected.contains(&id) {
                found += 1;
            }
            total += 1;
        }
    }
    found as f64 / total as f64
}

fn queries(dims: usize, clusters: usize, count: usize) -> Vec<Vec<f32>> {
    let mut state = 0xdead_beef_cafe_babeu64;
    let mut out = Vec::new();
    for q in 0..count {
        let cluster = q % clusters;
        let mut vector = vec![0.0f32; dims];
        for (d, v) in vector.iter_mut().enumerate() {
            let center = if d % clusters == cluster { 8.0 } else { 0.0 };
            *v = center + lcg(&mut state) * 2.0;
        }
        out.push(vector);
    }
    out
}

#[test]
fn hnsw_recall_and_ordering_are_consistent() {
    let docs = dataset(240, 16, 4);
    let qs = queries(16, 4, 12);
    let config = HnswConfig {
        m: 12,
        ef_construction: 96,
        ef_search: 96,
        quantization: Quantization::None,
    };
    let index = HnswIndex::build(&docs, DistanceMetric::Cosine, &config).unwrap();
    assert_eq!(index.len(), 240);
    assert_eq!(index.dims(), 16);
    assert!(index.contains("doc-0000"));
    assert_eq!(index.config(), &config);
    assert_eq!(index.metric(), DistanceMetric::Cosine);

    let recall = recall_at_k(&docs, DistanceMetric::Cosine, &qs, 5, &|q, k| {
        index.search(q, k, None).unwrap()
    });
    assert!(recall >= 0.9, "HNSW recall too low: {recall}");

    for query in &qs {
        let hits = index.search(query, 10, None).unwrap();
        assert_eq!(hits.len(), 10);
        for pair in hits.windows(2) {
            assert!(pair[0].1 > pair[1].1 || (pair[0].1 == pair[1].1 && pair[0].0 < pair[1].0));
        }
    }

    // Deterministic rebuild produces identical results.
    let rebuilt = HnswIndex::build(&docs, DistanceMetric::Cosine, &config).unwrap();
    assert_eq!(
        index.search(&qs[0], 7, None).unwrap(),
        rebuilt.search(&qs[0], 7, None).unwrap()
    );
}

#[test]
fn hnsw_incremental_upsert_delete_and_filtered_search() {
    let docs = dataset(60, 8, 3);
    let config = HnswConfig {
        m: 8,
        ef_construction: 64,
        ef_search: 64,
        quantization: Quantization::None,
    };
    let mut index = HnswIndex::build(&docs, DistanceMetric::L2, &config).unwrap();

    // Delete the exact nearest document and ensure it disappears from results.
    let target_id = "doc-0000";
    let target = docs.get(target_id).unwrap().vector.clone().unwrap();
    let top = index.search(&target, 1, None).unwrap();
    assert_eq!(top[0].0, target_id);
    assert!(index.delete(target_id));
    assert!(!index.delete(target_id));
    assert!(!index.contains(target_id));
    assert_eq!(index.len(), 59);
    let after_delete = index.search(&target, 3, None).unwrap();
    assert!(after_delete.iter().all(|(id, _)| id != target_id));

    // Upsert a brand-new point close to the target and verify it ranks first.
    let new_id = "inserted";
    index.upsert(new_id, &target).unwrap();
    assert_eq!(index.search(&target, 1, None).unwrap()[0].0, new_id);

    // Update an existing id with a vector moved to another cluster.
    let moved = docs.get("doc-0001").unwrap().vector.clone().unwrap();
    index.upsert("doc-0002", &moved).unwrap();
    assert!(index.contains("doc-0002"));
    assert_eq!(index.len(), 60);
    let hit = index.search(&moved, 2, None).unwrap();
    assert!(hit.iter().any(|(id, _)| id == "doc-0002"));

    // Filtered search returns only allowed ids and matches exact ordering.
    let allowed: BTreeSet<String> = docs
        .keys()
        .filter(|id| id.as_str() >= "doc-0010" && id.as_str() < "doc-0020")
        .cloned()
        .collect();
    let query = docs.get("doc-0005").unwrap().vector.clone().unwrap();
    let filtered = index.search(&query, 5, Some(&allowed)).unwrap();
    assert!(!filtered.is_empty());
    assert!(filtered.iter().all(|(id, _)| allowed.contains(id)));
    assert_eq!(filtered.len(), 5);
    for pair in filtered.windows(2) {
        assert!(pair[0].1 >= pair[1].1);
    }

    // Deleting every document resets dimensions so a new shape can be inserted.
    let remaining: Vec<String> = docs.keys().cloned().collect();
    for id in remaining {
        index.delete(&id);
    }
    index.delete(new_id);
    assert!(index.is_empty());
    assert_eq!(index.dims(), 0);
    index.upsert("fresh", &[1.0, 2.0, 3.0]).unwrap();
    assert_eq!(index.dims(), 3);
    assert_eq!(index.search(&[1.0, 2.0, 3.0], 1, None).unwrap()[0].0, "fresh");
}

#[test]
fn hnsw_quantization_sq8_and_binary() {
    let docs = dataset(160, 12, 4);
    let qs = queries(12, 4, 8);
    let mean_search_partial = |quantization| {
        let config = HnswConfig {
            m: 8,
            ef_construction: 64,
            ef_search: 80,
            quantization,
        };
        let index = HnswIndex::build(&docs, DistanceMetric::Cosine, &config).unwrap();
        let recall = recall_at_k(&docs, DistanceMetric::Cosine, &qs, 5, &|q, k| {
            index.search(q, k, None).unwrap()
        });
        for query in &qs {
            let hits = index.search(query, 4, None).unwrap();
            assert_eq!(hits.len(), 4);
            assert!(hits.iter().all(|(_, score)| score.is_finite()));
        }
        recall
    };
    let sq8 = mean_search_partial(Quantization::Sq8);
    let binary = mean_search_partial(Quantization::Binary);
    assert!(sq8 >= 0.75, "sq8 recall too low: {sq8}");
    assert!(binary >= 0.4, "binary recall too low: {binary}");
    assert!(
        sq8 >= binary,
        "expected scalar quantization to beat binary: {sq8} vs {binary}"
    );
}

#[test]
fn hnsw_state_persistence_roundtrip_and_corruption() {
    let docs = dataset(80, 8, 4);
    let config = HnswConfig {
        m: 8,
        ef_construction: 48,
        ef_search: 48,
        quantization: Quantization::Sq8,
    };
    let mut index = HnswIndex::build(&docs, DistanceMetric::Dot, &config).unwrap();
    assert!(index.delete("doc-0003"));
    index
        .upsert("extra", &[8.0, 0.0, 8.0, 0.0, 8.0, 0.0, 8.0, 0.0])
        .unwrap();

    let encoded = index.encode_state();
    let decoded = HnswIndex::decode_state(&encoded).unwrap();
    assert_eq!(decoded.len(), index.len());
    assert_eq!(decoded.dims(), index.dims());
    assert_eq!(decoded.config(), index.config());
    assert_eq!(decoded.metric(), index.metric());
    let query = vec![8.0, 0.0, 8.0, 0.0, 8.0, 0.0, 8.0, 0.0];
    assert_eq!(
        decoded.search(&query, 5, None).unwrap(),
        index.search(&query, 5, None).unwrap()
    );
    assert!(decoded.contains("extra"));
    assert!(!decoded.contains("doc-0003"));

    let mut corrupted = encoded.clone();
    corrupted[8] ^= 0xff;
    assert!(matches!(
        HnswIndex::decode_state(&corrupted),
        Err(SearchError::CorruptSnapshot(_))
    ));
    assert!(matches!(
        HnswIndex::decode_state(&encoded[..encoded.len() - 2]),
        Err(SearchError::CorruptSnapshot(_))
    ));

    let mut bad_version = encoded.clone();
    bad_version[4] = 42;
    let crc = crc32c(&bad_version[..bad_version.len() - 4]);
    let len = bad_version.len();
    bad_version[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        HnswIndex::decode_state(&bad_version),
        Err(SearchError::CorruptSnapshot(_))
    ));
}

#[test]
fn hnsw_validation_errors_are_reported() {
    let docs = dataset(5, 4, 2);
    let config = HnswConfig::default();
    let mut index = HnswIndex::build(&docs, DistanceMetric::Cosine, &config).unwrap();

    assert!(matches!(
        index.upsert("", &[1.0, 2.0, 3.0, 4.0]),
        Err(SearchError::InvalidDocument(_))
    ));
    assert!(matches!(
        index.upsert("empty", &[]),
        Err(SearchError::InvalidVector(_))
    ));
    assert!(matches!(
        index.upsert("nan", &[f32::NAN, 0.0, 0.0, 0.0]),
        Err(SearchError::InvalidVector(_))
    ));
    assert!(matches!(
        index.upsert("short", &[1.0, 2.0]),
        Err(SearchError::InvalidVectorDim {
            expected: 4,
            got: 2
        })
    ));
    assert!(matches!(
        index.search(&[1.0, 2.0], 1, None),
        Err(SearchError::InvalidVectorDim {
            expected: 4,
            got: 2
        })
    ));
    assert!(matches!(
        index.search(&[], 1, None),
        Err(SearchError::InvalidVector(_))
    ));
    assert!(index.search(&[1.0, 0.0, 0.0, 0.0], 0, None).unwrap().is_empty());

    for bad in [
        HnswConfig {
            m: 0,
            ..HnswConfig::default()
        },
        HnswConfig {
            ef_construction: 0,
            ..HnswConfig::default()
        },
        HnswConfig {
            ef_search: 0,
            ..HnswConfig::default()
        },
    ] {
        assert!(matches!(
            HnswIndex::build(&docs, DistanceMetric::Cosine, &bad),
            Err(SearchError::InvalidConfig(_))
        ));
    }

    let empty = HnswIndex::build(&BTreeMap::new(), DistanceMetric::Cosine, &config).unwrap();
    assert!(empty.is_empty());
    assert!(empty.search(&[1.0], 3, None).unwrap().is_empty());
}
