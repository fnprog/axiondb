use std::collections::{BTreeMap, BTreeSet};

use axion_schema::Value;
use axion_search::{
    decode_snapshot, encode_snapshot, Bm25Index, BitmapFilterIndex, DistanceMetric, Document,
    FacetBucket, FacetRequest, Filter, GeoPoint, HnswConfig, HnswIndex, HybridMethod, IvfConfig,
    Quantization, Regex, SearchIndex, SearchIndexConfig, SearchQuery, VectorIndex,
};

struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1))
    }
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn f32(&mut self) -> f32 {
        ((self.next() >> 40) as u32 as f32 / (1u32 << 24) as f32) - 0.5
    }
    fn bool(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

const WORDS: &[&str] = &["alpha", "beta", "gamma", "delta", "fox", "turtle", "42", "walrus"];
const LANGS: &[&str] = &["en", "fr", "de", "es"];
const GEO_POINTS: &[(f64, f64)] = &[
    (37.7749, -122.4194),
    (37.8044, -122.2712),
    (40.7128, -74.0060),
    (51.5074, -0.1278),
    (-33.8688, 151.2093),
];

fn random_docs(seed: u64, n: usize, dims: usize) -> BTreeMap<String, Document> {
    let mut rng = Lcg::new(seed);
    let mut docs = BTreeMap::new();
    for i in 0..n {
        let id = format!("doc-{i:03}");
        let mut doc = Document::new(&id);
        if rng.below(10) != 0 {
            let mut text = String::new();
            for _ in 0..(1 + rng.below(4)) {
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str(WORDS[rng.below(WORDS.len() as u64) as usize]);
            }
            doc = doc.with_text(text);
        }
        if rng.below(10) != 0 {
            let vector: Vec<f32> = (0..dims).map(|_| rng.f32() * 4.0).collect();
            doc = doc.with_vector(vector);
        }
        if rng.below(10) != 0 {
            doc = doc.with_attribute("price", Value::Int(rng.below(21) as i64 - 5));
        }
        if rng.below(10) != 0 {
            doc = doc.with_attribute("score", Value::Float(rng.f32() as f64 * 4.0));
        }
        if rng.below(10) != 0 {
            doc = doc.with_attribute(
                "lang",
                Value::Text(LANGS[rng.below(LANGS.len() as u64) as usize].to_string()),
            );
        }
        if rng.below(10) != 0 {
            let active = rng.bool();
            doc = doc.with_attribute("active", Value::Bool(active));
        }
        if rng.below(10) != 0 {
            let (lat, lon) = GEO_POINTS[rng.below(GEO_POINTS.len() as u64) as usize];
            let jitter_lat = lat + mp(&mut rng, 50);
            let jitter_lon = lon + mp(&mut rng, 50);
            let text = if rng.below(8) == 0 {
                "not-a-point".to_string()
            } else {
                format!("{jitter_lat:.4},{jitter_lon:.4}")
            };
            doc = doc.with_attribute("location", Value::Text(text));
        }
        docs.insert(id, doc);
    }
    docs
}

fn mp(rng: &mut Lcg, scale: u64) -> f64 {
    (rng.below(2 * scale + 1) as f64 - scale as f64) / 100.0
}
fn random_filter(rng: &mut Lcg, depth: usize) -> Filter {
    if depth >= 3 || rng.below(10) < 6 {
        match rng.below(12) {
            0 => Filter::eq(
                "lang",
                Value::Text(LANGS[rng.below(LANGS.len() as u64) as usize].to_string()),
            ),
            1 => Filter::ne(
                "lang",
                Value::Text(LANGS[rng.below(LANGS.len() as u64) as usize].to_string()),
            ),
            2 => {
                let op = rng.below(4);
                let value = Value::Int(rng.below(25) as i64 - 5);
                match op {
                    0 => Filter::lt("price", value),
                    1 => Filter::le("price", value),
                    2 => Filter::gt("price", value),
                    _ => Filter::ge("price", value),
                }
            }
            3 => Filter::lt("score", Value::Float(rng.f32() as f64 * 4.0)),
            4 => Filter::eq("price", Value::Float(rng.below(25) as f64 - 5.0)),
            5 => Filter::in_list(
                "lang",
                vec![
                    Value::Int(1),
                    Value::Text(LANGS[rng.below(LANGS.len() as u64) as usize].to_string()),
                    Value::Null,
                ],
            ),
            6 => Filter::eq("active", Value::Bool(rng.bool())),
            7 => {
                let (lat, lon) = GEO_POINTS[rng.below(GEO_POINTS.len() as u64) as usize];
                let center = GeoPoint::new(
                    (lat + (rng.below(100) as f64 - 50.0) / 50.0).clamp(-90.0, 90.0),
                    (lon + (rng.below(100) as f64 - 50.0) / 50.0).clamp(-180.0, 180.0),
                )
                .unwrap();
                Filter::geo_radius("location", center, rng.below(3000) as f64).unwrap()
            }
            8 => {
                let min = GeoPoint::new(-60.0, -160.0).unwrap();
                let max = GeoPoint::new(60.0, 160.0).unwrap();
                Filter::geo_bbox("location", min, max).unwrap()
            }
            9 => Filter::eq("missing", Value::Int(rng.below(5) as i64)),
            10 => Filter::not(Filter::eq(
                "lang",
                Value::Text(LANGS[rng.below(LANGS.len() as u64) as usize].to_string()),
            )),
            _ => {
                let a = Filter::eq("active", Value::Bool(true));
                let b = Filter::eq("lang", Value::Text("fr".to_string()));
                Filter::or(vec![a, b])
            }
        }
    } else {
        let children: Vec<Filter> = (0..(1 + rng.below(3)))
            .map(|_| random_filter(rng, depth + 1))
            .collect();
        match rng.below(4) {
            0 => Filter::and(children),
            1 => Filter::or(children),
            2 => Filter::not(random_filter(rng, depth + 1)),
            _ => Filter::and(vec![random_filter(rng, depth + 1)]),
        }
    }
}

fn random_query_vector(rng: &mut Lcg, dims: usize) -> Vec<f32> {
    (0..dims).map(|_| rng.f32() * 4.0).collect()
}

fn random_text_query(rng: &mut Lcg) -> String {
    let mut out = String::new();
    for _ in 0..(1 + rng.below(3)) {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(WORDS[rng.below(WORDS.len() as u64) as usize]);
    }
    out
}

fn brute_filtered(docs: &BTreeMap<String, Document>, filter: Option<&Filter>) -> Vec<String> {
    docs.iter()
        .filter(|(_, d)| filter.map_or(true, |f| f.matches(d)))
        .map(|(id, _)| id.clone())
        .collect()
}

fn brute_vector(
    docs: &BTreeMap<String, Document>,
    metric: DistanceMetric,
    query: &[f32],
    filter: Option<&Filter>,
    limit: usize,
) -> Vec<(String, f64)> {
    let mut scored: Vec<(String, f64)> = docs
        .iter()
        .filter(|(_, d)| filter.map_or(true, |f| f.matches(d)))
        .filter_map(|(id, d)| {
            d.vector
                .as_ref()
                .map(|v| (id.clone(), metric.score(query, v)))
        })
        .collect();
    scored.sort_by(|x, y| y.1.total_cmp(&x.1).then_with(|| x.0.cmp(&y.0)));
    scored.truncate(limit);
    scored
}

fn normalize_scores(results: &[(String, f64)]) -> BTreeMap<String, f64> {
    if results.is_empty() {
        return BTreeMap::new();
    }
    let min = results.iter().map(|(_, s)| *s).fold(f64::INFINITY, f64::min);
    let max = results.iter().map(|(_, s)| *s).fold(f64::NEG_INFINITY, f64::max);
    let span = max - min;
    results
        .iter()
        .map(|(id, score)| {
            (
                id.clone(),
                if span.abs() <= f64::EPSILON {
                    1.0
                } else {
                    (score - min) / span
                },
            )
        })
        .collect()
}

fn expected_fuse(
    method: &HybridMethod,
    vec_results: Vec<(String, f64)>,
    text_results: Vec<(String, f64)>,
    limit: usize,
) -> Vec<(String, f64)> {
    let mut candidates = BTreeSet::new();
    for (id, _) in vec_results.iter().chain(text_results.iter()) {
        candidates.insert(id.clone());
    }
    let vec_rank: BTreeMap<&str, usize> = vec_results
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (id.as_str(), i + 1))
        .collect();
    let text_rank: BTreeMap<&str, usize> = text_results
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (id.as_str(), i + 1))
        .collect();
    let (vn, tn) = match method {
        HybridMethod::Weighted { .. } => (normalize_scores(&vec_results), normalize_scores(&text_results)),
        HybridMethod::Rrf { .. } => (BTreeMap::new(), BTreeMap::new()),
    };
    let mut hits: Vec<(String, f64)> = candidates
        .into_iter()
        .map(|id| {
            let score = match method {
                HybridMethod::Rrf { k } => {
                    let mut s = 0.0;
                    if let Some(r) = vec_rank.get(id.as_str()) {
                        s += 1.0 / (k + *r as f64);
                    }
                    if let Some(r) = text_rank.get(id.as_str()) {
                        s += 1.0 / (k + *r as f64);
                    }
                    s
                }
                HybridMethod::Weighted {
                    vector_weight,
                    text_weight,
                } => {
                    vector_weight * vn.get(&id).copied().unwrap_or(0.0)
                        + text_weight * tn.get(&id).copied().unwrap_or(0.0)
                }
            };
            (id, score)
        })
        .collect();
    hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    hits.truncate(limit);
    hits
}

#[test]
fn randomized_filter_index_and_search_queries_match_bruteforce_oracle() {
    for seed in 0..4u64 {
        let docs = random_docs(0x51A7 + seed, 32, 4);
        let mut rng = Lcg::new(seed.wrapping_mul(31) + 7);
        let bitmap = BitmapFilterIndex::build(&docs);
        for _ in 0..120 {
            let filter = random_filter(&mut rng, 0);
            filter.validate().unwrap();
            let expected = brute_filtered(&docs, Some(&filter));
            assert_eq!(
                bitmap.matching_ids(&filter),
                expected,
                "bitmap mismatch seed={seed} filter={filter:?}"
            );
            let bits = bitmap.evaluate(&filter);
            assert_eq!(bits.count(), expected.len());
        }

        // Exact vector search matches brute force for every metric, with and without filters.
        let metrics = [DistanceMetric::Cosine, DistanceMetric::Dot, DistanceMetric::L2];
        for metric in metrics {
            let mut index = SearchIndex::new(SearchIndexConfig {
                metric,
                ..SearchIndexConfig::default()
            })
            .unwrap();
            for doc in docs.values() {
                index.upsert(doc.clone()).unwrap();
            }
            for qi in 0..30 {
                let limit = rng.below(9) as usize;
                let query_vec = random_query_vector(&mut rng, 4);
                let filter = if qi % 2 == 0 {
                    Some(random_filter(&mut rng, 0))
                } else {
                    None
                };
                let query = SearchQuery::new()
                    .by_vector(query_vec.clone())
                    .limit(limit);
                let query = if let Some(f) = &filter {
                    query.filter(f.clone())
                } else {
                    query
                };
                let (hits, plan) = index.search_with_plan(&query).unwrap();
                let expected = brute_vector(&docs, metric, &query_vec, filter.as_ref(), limit);
                assert_eq!(hits.len(), expected.len(), "seed={seed} plan={plan:?}");
                for (got, (id, score)) in hits.iter().zip(&expected) {
                    assert_eq!(&got.id, id, "vector order metric={metric:?} plan={plan:?}");
                    assert!(
                        (got.score - *score).abs() < 1e-12,
                        "score {} != {}",
                        got.score,
                        score
                    );
                }
            }

            // Text-only queries match direct BM25 search over the same corpus and filter.
            let bm25 = Bm25Index::build(&docs, SearchIndexConfig::default().bm25);
            for qi in 0..20 {
                let limit = rng.below(8) as usize;
                let text = random_text_query(&mut rng);
                let filter = if qi % 2 == 0 {
                    Some(random_filter(&mut rng, 0))
                } else {
                    None
                };
                let query = SearchQuery::new().by_text(text.clone()).limit(limit);
                let query = if let Some(f) = &filter {
                    query.filter(f.clone())
                } else {
                    query
                };
                let (hits, plan) = index.search_with_plan(&query).unwrap();
                let matched: Option<BTreeSet<String>> = filter.as_ref().map(|f| {
                    docs.iter()
                        .filter(|(_, d)| f.matches(d))
                        .map(|(id, _)| id.clone())
                        .collect()
                });
                let allow = |id: &str| matched.as_ref().map_or(true, |set| set.contains(id));
                let mut expected = bm25.search(&text, Some(&allow));
                expected.truncate(limit);
                assert_eq!(
                    hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
                    expected.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
                    "text order seed={seed} plan={plan:?} filter={filter:?} text={text:?}"
                );
            }

            // Hybrid queries match a direct fused oracle over filtered components.
            let bm25 = Bm25Index::build(&docs, SearchIndexConfig::default().bm25);
            for qi in 0..24 {
                let limit = rng.below(7) as usize;
                let query_vec = random_query_vector(&mut rng, 4);
                let text = random_text_query(&mut rng);
                let method = if qi % 3 == 0 {
                    HybridMethod::Rrf { k: 10.0 + rng.below(50) as f64 }
                } else {
                    HybridMethod::Weighted {
                        vector_weight: rng.below(10) as f64 / 10.0,
                        text_weight: 0.5 + rng.below(10) as f64 / 10.0,
                    }
                };
                let filter = if qi % 2 == 0 {
                    Some(random_filter(&mut rng, 0))
                } else {
                    None
                };
                let query = SearchQuery::new()
                    .by_vector(query_vec.clone())
                    .by_text(text.clone())
                    .hybrid(method.clone())
                    .limit(limit);
                let query = if let Some(f) = &filter {
                    query.filter(f.clone())
                } else {
                    query
                };
                let (hits, plan) = index.search_with_plan(&query).unwrap();
                let vec_results = brute_vector(&docs, metric, &query_vec, filter.as_ref(), limit);
                let matched: Option<BTreeSet<String>> = filter.as_ref().map(|f| {
                    docs.iter()
                        .filter(|(_, d)| f.matches(d))
                        .map(|(id, _)| id.clone())
                        .collect()
                });
                let allow = |id: &str| matched.as_ref().map_or(true, |set| set.contains(id));
                let mut text_results = bm25.search(&text, Some(&allow));
                text_results.truncate(limit);
                let expected = expected_fuse(&method, vec_results, text_results, limit);
                assert_eq!(
                    hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
                    expected.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
                    "hybrid order seed={seed} metric={metric:?} plan={plan:?} filter={filter:?} method={method:?}"
                );
                for (got, (_, score)) in hits.iter().zip(&expected) {
                    assert!(
                        (got.score - *score).abs() < 1e-12,
                        "hybrid score {} != {} plan={plan:?}",
                        got.score,
                        score
                    );
                }
            }
        }

        // Snapshot roundtrip preserves documents and queries.
        let mut index = SearchIndex::new(SearchIndexConfig::default()).unwrap();
        for doc in docs.values() {
            index.upsert(doc.clone()).unwrap();
        }
        let encoded = encode_snapshot(&index);
        let mut decoded = decode_snapshot(&encoded).unwrap();
        let q = SearchQuery::new()
            .by_text("walrus fox")
            .by_vector(vec![0.1, -0.2, 0.3, -0.4])
            .limit(5);
        assert_eq!(
            index.search(&q).unwrap(),
            decoded.search(&q).unwrap(),
            "snapshot roundtrip changed search results"
        );
    }
}

#[test]
fn randomized_facets_match_bruteforce_counts() {
    for seed in 0..3u64 {
        let docs = random_docs(0xFA0E7 + seed, 40, 3);
        let mut rng = Lcg::new(seed + 91);
        let mut index = SearchIndex::new(SearchIndexConfig::default()).unwrap();
        for doc in docs.values() {
            index.upsert(doc.clone()).unwrap();
        }
        for _ in 0..40 {
            let filter = random_filter(&mut rng, 0);
            let req = if rng.bool() {
                FacetRequest::terms("lang", 1 + rng.below(4) as usize)
            } else {
                FacetRequest::range("price", -10.0, 20.0, 5.0)
            };
            let got = index
                .facets(Some(&filter), std::slice::from_ref(&req))
                .unwrap();
            assert_eq!(got.len(), 1);
            let matched: Vec<&Document> = docs
                .values()
                .filter(|d| filter.matches(d))
                .collect();
            match &req {
                FacetRequest::Terms { column, limit } => {
                    let mut counts: BTreeMap<Value, usize> = BTreeMap::new();
                    for doc in &matched {
                        if let Some(v) = doc.attributes.get(column) {
                            if !v.is_null() {
                                *counts.entry(v.clone()).or_insert(0) += 1;
                            }
                        }
                    }
                    let mut entries: Vec<(Value, usize)> = counts.into_iter().collect();
                    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| axion_schema::cmp_value(&a.0, &b.0)));
                    entries.truncate(*limit);
                    let expected: Vec<FacetBucket> = entries
                        .into_iter()
                        .map(|(key, count)| FacetBucket { key, count })
                        .collect();
                    assert_eq!(got[0].buckets, expected);
                }
                FacetRequest::Range {
                    column,
                    start,
                    end,
                    width,
                } => {
                    let bucket_count = ((*end - *start) / *width).ceil() as usize;
                    let mut counts = vec![0usize; bucket_count];
                    for doc in &matched {
                        let v = match doc.attributes.get(column) {
                            Some(Value::Int(v)) => *v as f64,
                            Some(Value::Float(v)) => *v,
                            _ => continue,
                        };
                        if !v.is_finite() || v < *start || v >= *end {
                            continue;
                        }
                        let mut idx = ((v - *start) / *width).floor() as usize;
                        if idx >= bucket_count {
                            idx = bucket_count - 1;
                        }
                        counts[idx] += 1;
                    }
                    assert_eq!(
                        got[0].buckets.iter().map(|b| b.count).collect::<Vec<_>>(),
                        counts
                    );
                }
            }
        }
    }
}

#[test]
fn randomized_ivf_hnsw_and_vector_flat_sanity() {
    for seed in 0..3u64 {
        let docs = random_docs(0x1A2B3 + seed, 60, 4);
        let mut rng = Lcg::new(seed + 1234);
        for metric in [DistanceMetric::Cosine, DistanceMetric::Dot, DistanceMetric::L2] {
            let flat = VectorIndex::build(&docs, metric, &IvfConfig::default()).unwrap();
            let ivf = VectorIndex::build(
                &docs,
                metric,
                &IvfConfig {
                    clusters: Some(5),
                    nprobe: 5,
                    rerank: Some(16),
                },
            )
            .unwrap();
            let partial = VectorIndex::build(
                &docs,
                metric,
                &IvfConfig {
                    clusters: Some(5),
                    nprobe: 1,
                    rerank: Some(8),
                },
            )
            .unwrap();
            for _ in 0..12 {
                let q = random_query_vector(&mut rng, 4);
                let k = 1 + rng.below(8) as usize;
                let expected = flat.search(&q, k, None).unwrap();
                let full = ivf.search(&q, k, None).unwrap();
                assert_eq!(full.len(), expected.len());
                for ((ia, _), (ib, _)) in full.iter().zip(&expected) {
                    assert_eq!(ia, ib, "full-probe IVF must match flat for {metric:?}");
                }
                let approx = partial.search(&q, k, None).unwrap();
                assert!(approx.len() <= k);
                let mut seen = BTreeSet::new();
                for (id, _) in &approx {
                    assert!(seen.insert(id.clone()));
                    assert!(docs.get(id).is_some_and(|d| d.vector.is_some()));
                }
                for pair in approx.windows(2) {
                    assert!(pair[0].1 > pair[1].1 || (pair[0].1 == pair[1].1 && pair[0].0 < pair[1].0));
                }
            }

            for quantization in [Quantization::None, Quantization::Sq8, Quantization::Binary] {
                let config = HnswConfig {
                    m: 8,
                    ef_construction: 64,
                    ef_search: 64,
                    quantization,
                };
                let hnsw = HnswIndex::build(&docs, metric, &config).unwrap();
                let state = hnsw.encode_state();
                let restored = HnswIndex::decode_state(&state).unwrap();
                for _ in 0..8 {
                    let q = random_query_vector(&mut rng, 4);
                    let k = 1 + rng.below(10) as usize;
                    let hits = hnsw.search(&q, k, None).unwrap();
                    let restored_hits = restored.search(&q, k, None).unwrap();
                    assert_eq!(hits, restored_hits, "HNSW state roundtrip changed results");
                    assert!(hits.len() <= k);
                    let mut seen = BTreeSet::new();
                    for (id, _) in &hits {
                        assert!(seen.insert(id.clone()));
                        assert!(docs.get(id).is_some_and(|d| d.vector.is_some()));
                    }
                    for pair in hits.windows(2) {
                        assert!(
                            pair[0].1 > pair[1].1
                                || (pair[0].1 == pair[1].1 && pair[0].0 < pair[1].0)
                        );
                    }
                }
            }
        }
    }
}


#[derive(Clone)]
enum RNode {
    Lit(char),
    Any,
    Class { negated: bool, items: Vec<(char, char)> },
    AnchorStart,
    AnchorEnd,
    Concat(Vec<RNode>),
    Alt(Vec<RNode>),
    Repeat { node: Box<RNode>, min: usize, max: Option<usize> },
}

impl RNode {
    fn regex(&self) -> String {
        match self {
            RNode::Lit(c) => c.to_string(),
            RNode::Any => ".".to_string(),
            RNode::Class { negated, items } => {
                let mut s = String::from("[");
                if *negated {
                    s.push('^');
                }
                for (lo, hi) in items {
                    if lo == hi {
                        s.push(*lo);
                    } else {
                        s.push(*lo);
                        s.push('-');
                        s.push(*hi);
                    }
                }
                s.push(']');
                s
            }
            RNode::AnchorStart => "^".to_string(),
            RNode::AnchorEnd => "$".to_string(),
            RNode::Concat(nodes) => nodes.iter().map(RNode::regex).collect(),
            RNode::Alt(nodes) => {
                let parts: Vec<String> = nodes.iter().map(RNode::regex).collect();
                format!("({})", parts.join("|"))
            }
            RNode::Repeat { node, min, max } => {
                let body = match &**node {
                    RNode::Concat(_) | RNode::Alt(_) | RNode::Repeat { .. } => {
                        format!("({})", node.regex())
                    }
                    _ => node.regex(),
                };
                match max {
                    Some(m) if *m == *min => format!("{body}{{{min}}}"),
                    Some(m) => format!("{body}{{{min},{m}}}"),
                    None if *min == 0 => format!("{body}*"),
                    None if *min == 1 => format!("{body}+"),
                    None => format!("{body}{{{min},}}"),
                }
            }
        }
    }

    fn random(rng: &mut Lcg, depth: usize) -> RNode {
        if depth >= 2 || rng.below(10) < 5 {
            return match rng.below(10) {
                0..=4 => RNode::Lit(['a', 'b', 'c'][rng.below(3) as usize]),
                5 | 6 => RNode::Any,
                7 => RNode::Class {
                    negated: rng.bool(),
                    items: if rng.bool() {
                        vec![('a', 'b')]
                    } else {
                        vec![('a', 'a'), ('c', 'c')]
                    },
                },
                8 => RNode::AnchorStart,
                _ => RNode::AnchorEnd,
            };
        }
        match rng.below(10) {
            0..=3 => {
                let parts = (0..1 + rng.below(3))
                    .map(|_| RNode::random(rng, depth + 1))
                    .collect();
                RNode::Concat(parts)
            }
            4 | 5 => {
                let parts = (0..2 + rng.below(2))
                    .map(|_| RNode::random(rng, depth + 1))
                    .collect();
                RNode::Alt(parts)
            }
            _ => {
                let node = Box::new(RNode::random(rng, depth + 1));
                let (min, max) = match rng.below(4) {
                    0 => (0, None),
                    1 => (1, None),
                    2 => (0, Some(1)),
                    _ => {
                        let m = 1 + rng.below(2) as usize;
                        (m, Some(m + rng.below(2) as usize))
                    }
                };
                RNode::Repeat { node, min, max }
            }
        }
    }
}

fn char_matches(ch: char, case_insensitive: bool, node: &RNode) -> bool {
    let fold = |c: char| if case_insensitive { c.to_ascii_lowercase() } else { c };
    let c = fold(ch);
    match node {
        RNode::Lit(l) => c == fold(*l),
        RNode::Any => true,
        RNode::Class { negated, items } => {
            let hit = items.iter().any(|(lo, hi)| {
                let lo = fold(*lo);
                let hi = fold(*hi);
                if case_insensitive && lo > hi {
                    // Only ASCII case folding is generated; this branch is unreachable.
                    c >= hi && c <= lo
                } else {
                    c >= lo && c <= hi
                }
            });
            hit != *negated
        }
        _ => false,
    }
}

fn match_ends(node: &RNode, chars: &[char], pos: usize, ci: bool) -> BTreeSet<usize> {
    let len = chars.len();
    match node {
        RNode::Lit(_) | RNode::Any | RNode::Class { .. } => {
            let mut out = BTreeSet::new();
            if pos < len && char_matches(chars[pos], ci, node) {
                out.insert(pos + 1);
            }
            out
        }
        RNode::AnchorStart => {
            let mut out = BTreeSet::new();
            if pos == 0 {
                out.insert(pos);
            }
            out
        }
        RNode::AnchorEnd => {
            let mut out = BTreeSet::new();
            if pos == len {
                out.insert(pos);
            }
            out
        }
        RNode::Concat(parts) => {
            let mut current = BTreeSet::from([pos]);
            for part in parts {
                let mut next = BTreeSet::new();
                for &p in &current {
                    next.extend(match_ends(part, chars, p, ci));
                }
                current = next;
                if current.is_empty() {
                    break;
                }
            }
            current
        }
        RNode::Alt(alts) => {
            let mut out = BTreeSet::new();
            for alt in alts {
                out.extend(match_ends(alt, chars, pos, ci));
            }
            out
        }
        RNode::Repeat { node, min, max } => {
            let mut current = BTreeSet::from([pos]);
            let mut out = BTreeSet::new();
            match max {
                Some(max) => {
                    for count in 0..=*max {
                        if count >= *min {
                            out.extend(current.iter().copied());
                        }
                        let mut next = BTreeSet::new();
                        for &p in &current {
                            next.extend(match_ends(node, chars, p, ci));
                        }
                        current = next;
                        if current.is_empty() {
                            break;
                        }
                    }
                }
                None => {
                    for _ in 0..*min {
                        let mut next = BTreeSet::new();
                        for &p in &current {
                            next.extend(match_ends(node, chars, p, ci));
                        }
                        current = next;
                        if current.is_empty() {
                            break;
                        }
                    }
                    // Closure over arbitrary additional repetitions.
                    let mut frontier = current.clone();
                    out.extend(frontier.iter().copied());
                    for _ in 0..=len + 1 {
                        let mut next = BTreeSet::new();
                        for &p in &frontier {
                            for q in match_ends(node, chars, p, ci) {
                                if !out.contains(&q) {
                                    next.insert(q);
                                }
                            }
                        }
                        if next.is_empty() {
                            break;
                        }
                        out.extend(next.iter().copied());
                        frontier = next;
                    }
                }
            }
            out
        }
    }
}

fn oracle_regex_match(node: &RNode, text: &str, ci: bool) -> bool {
    let chars: Vec<char> = text.chars().collect();
    for start in 0..=chars.len() {
        if !match_ends(node, &chars, start, ci).is_empty() {
            return true;
        }
    }
    false
}

#[test]
fn randomized_regex_subset_matches_reference_automaton() {
    let alphabet = ['a', 'b', 'c', 'A', 'B'];
    for seed in 0..4u64 {
        let mut rng = Lcg::new(0xAE60 + seed);
        for _ in 0..80 {
            let ast = RNode::random(&mut rng, 0);
            let pattern = ast.regex();
            for ci in [false, true] {
                let regex = Regex::compile_with(&pattern, ci)
                    .unwrap_or_else(|e| panic!("pattern {pattern:?} failed: {e:?}"));
                for _ in 0..12 {
                    let len = rng.below(6) as usize;
                    let text: String = (0..len)
                        .map(|_| alphabet[rng.below(alphabet.len() as u64) as usize])
                        .collect();
                    assert_eq!(
                        regex.is_match(&text),
                        oracle_regex_match(&ast, &text, ci),
                        "pattern={pattern:?} ci={ci} text={text:?}"
                    );
                }
            }
        }
    }
}
