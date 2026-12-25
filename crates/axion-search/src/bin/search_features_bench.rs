//! Deterministic feature benchmark for `axion-search` covering the full-text,
//! filtering, faceting, regex, geo, hybrid, and vector features inspired by
//! Meilisearch and Qdrant.
//!
//! Usage:
//!   search_features_bench [--n 1000] [--dims 32] [--clusters 8]
//!                         [--queries 100] [--k 10] [--json-out PATH]
//!   search_features_bench --self-check

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::time::Instant;

use axion_schema::Value;
use axion_search::{
    DistanceMetric, Document, FacetRequest, Filter, GeoPoint, HnswConfig, HnswIndex, HybridMethod,
    IvfConfig, Quantization, RegexQuery, SearchIndex, SearchIndexConfig, SearchQuery, VectorIndex,
};

const DATASET_SEED: u64 = 0x51a7_0000_1234_5678;
const QUERY_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const IVF_NPROBE: usize = 8;
const HNSW_M: usize = 16;
const HNSW_EF_CONSTRUCTION: usize = 100;
const HNSW_EF_SEARCH: usize = 64;
const SF_LAT: f64 = 37.7749;
const SF_LON: f64 = -122.4194;
const TEXT_QUERIES: [&str; 5] = [
    "quick brown fox",
    "vector database",
    "phoenix",
    "rare keyword",
    "alpha beta",
];

fn lcg(state: &mut u64) -> f32 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let bits = (*state >> 40) as u32;
    bits as f32 / (1u32 << 24) as f32 - 0.5
}

fn generate_vectors(n: usize, dims: usize, clusters: usize) -> Vec<Vec<f32>> {
    let mut state = DATASET_SEED;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let cluster = i % clusters;
        let mut vector = vec![0.0f32; dims];
        for (d, v) in vector.iter_mut().enumerate() {
            let center = if d % clusters == cluster { 8.0 } else { 0.0 };
            *v = center + lcg(&mut state);
        }
        out.push(vector);
    }
    out
}

fn generate_queries(dims: usize, clusters: usize, count: usize) -> Vec<Vec<f32>> {
    let mut state = QUERY_SEED;
    let mut out = Vec::with_capacity(count);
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

fn text_for(i: usize) -> String {
    let mut text = format!(
        "alpha beta gamma delta doc{i:04} code{:03}",
        (i * 17) % 1000
    );
    if i % 7 == 0 {
        text.push_str(" quick brown fox searchable benchmark text");
    }
    if i % 5 == 0 {
        text.push_str(" vector database hybrid search");
    }
    if i % 11 == 0 {
        text.push_str(&format!(" phoenix phoenix{:02}", i % 100));
    }
    if i % 13 == 0 {
        text.push_str(" rare keyword nebula");
    }
    text
}

fn geo_for(i: usize) -> (f64, f64) {
    const BASES: [(f64, f64); 4] = [
        (37.7749, -122.4194),
        (40.7128, -74.0060),
        (51.5074, -0.1278),
        (35.6762, 139.6503),
    ];
    let (lat, lon) = BASES[i % BASES.len()];
    let dlat = (((i * 13) % 101) as f64 - 50.0) * 0.001;
    let dlon = (((i * 7) % 101) as f64 - 50.0) * 0.001;
    (lat + dlat, lon + dlon)
}

fn build_docs(n: usize, dims: usize, clusters: usize) -> Vec<Document> {
    let vectors = generate_vectors(n, dims, clusters);
    let mut docs = Vec::with_capacity(n);
    for (i, vector) in vectors.into_iter().enumerate() {
        let (lat, lon) = geo_for(i);
        docs.push(
            Document::new(format!("doc-{i:04}"))
                .with_vector(vector)
                .with_text(text_for(i))
                .with_attribute(
                    "lang",
                    Value::Text(["en", "fr", "de", "es"][i % 4].to_string()),
                )
                .with_attribute("category", Value::Int((i % 10) as i64))
                .with_attribute("price", Value::Int((i % 1000) as i64))
                .with_attribute("location", Value::Text(format!("{lat:.6},{lon:.6}"))),
        );
    }
    docs
}

fn fnv_f32s(vectors: &[Vec<f32>]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for vector in vectors {
        for value in vector {
            for byte in value.to_bits().to_le_bytes() {
                h ^= byte as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
    }
    h
}

fn nearest_rank(sorted: &[f64], pct: f64) -> f64 {
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil().max(1.0) as usize;
    sorted[rank.min(sorted.len()) - 1]
}

struct LatencyStats {
    p50: f64,
    p95: f64,
    p99: f64,
    min: f64,
    max: f64,
    mean: f64,
    ops_per_sec: f64,
}

fn percentile_stats(latencies_ms: &[f64]) -> LatencyStats {
    let mut sorted = latencies_ms.to_vec();
    sorted.sort_by(f64::total_cmp);
    let total: f64 = sorted.iter().sum();
    LatencyStats {
        p50: nearest_rank(&sorted, 50.0),
        p95: nearest_rank(&sorted, 95.0),
        p99: nearest_rank(&sorted, 99.0),
        min: sorted[0],
        max: sorted[sorted.len() - 1],
        mean: total / sorted.len() as f64,
        ops_per_sec: latencies_ms.len() as f64 / (total / 1000.0),
    }
}

struct Workload {
    config: &'static str,
    build_ms: f64,
    queries: usize,
    latency_ms: LatencyStats,
    recall_at_k: Option<f64>,
    result_count_avg: f64,
    result_count_min: usize,
    result_count_max: usize,
    verified: bool,
}

fn measure<F>(queries: usize, mut run: F) -> Result<(LatencyStats, f64, usize, usize, bool), String>
where
    F: FnMut(usize) -> Result<(usize, bool), String>,
{
    let mut latencies = Vec::with_capacity(queries);
    let mut counts = Vec::with_capacity(queries);
    let mut verified = true;
    for qi in 0..queries {
        let t0 = Instant::now();
        let (count, ok) = run(qi)?;
        latencies.push(t0.elapsed().as_secs_f64() * 1000.0);
        counts.push(count);
        if !ok {
            verified = false;
        }
    }
    let stats = percentile_stats(&latencies);
    let avg = counts.iter().sum::<usize>() as f64 / counts.len() as f64;
    let min = *counts.iter().min().unwrap_or(&0);
    let max = *counts.iter().max().unwrap_or(&0);
    Ok((stats, avg, min, max, verified))
}

fn json_escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

fn render_json(
    n: usize,
    dims: usize,
    clusters: usize,
    query_count: usize,
    k: usize,
    dataset_checksum: u64,
    queries_checksum: u64,
    ingest_ms: f64,
    rebuild_ms: f64,
    results: &[Workload],
) -> String {
    let mut out = String::new();
    out.push_str("{\n");
    out.push_str("  \"engine\": \"axion-search\",\n");
    out.push_str(&format!(
        "  \"parameters\": {{\"n\": {n}, \"dims\": {dims}, \"clusters\": {clusters}, \
         \"queries\": {query_count}, \"k\": {k}, \"metric\": \"l2\", \
         \"ivf_nprobe\": {IVF_NPROBE}, \"ivf_clusters\": \"auto ceil(sqrt(n))\", \
         \"hnsw_m\": {HNSW_M}, \"hnsw_ef_construction\": {HNSW_EF_CONSTRUCTION}, \
         \"hnsw_ef_search\": {HNSW_EF_SEARCH}, \"hnsw_quantization\": \"none\"}},\n"
    ));
    out.push_str(&format!(
        "  \"dataset_checksum_fnv1a64\": \"{dataset_checksum:016x}\",\n"
    ));
    out.push_str(&format!(
        "  \"queries_checksum_fnv1a64\": \"{queries_checksum:016x}\",\n"
    ));
    out.push_str(&format!(
        "  \"ingest_ms\": {ingest_ms:.4}, \"docs_per_sec\": {:.2},\n",
        n as f64 / (ingest_ms / 1000.0)
    ));
    out.push_str(&format!(
        "  \"search_index_rebuild_ms\": {rebuild_ms:.4},\n"
    ));
    out.push_str("  \"results\": [\n");
    for (idx, r) in results.iter().enumerate() {
        let recall = r
            .recall_at_k
            .map(|v| format!("{v:.6}"))
            .unwrap_or_else(|| "null".to_string());
        out.push_str(&format!(
            "    {{\"config\": \"{}\", \"build_ms\": {:.4}, \"queries\": {}, \
             \"ops_per_sec\": {:.2}, \"latency_ms\": {{\"p50\": {:.6}, \"p95\": {:.6}, \
             \"p99\": {:.6}, \"mean\": {:.6}, \"min\": {:.6}, \"max\": {:.6}}}, \
             \"recall_at_k\": {}, \"result_count_avg\": {:.2}, \
             \"result_count_min\": {}, \"result_count_max\": {}, \"verified\": {}}}",
            json_escape(r.config),
            r.build_ms,
            r.queries,
            r.latency_ms.ops_per_sec,
            r.latency_ms.p50,
            r.latency_ms.p95,
            r.latency_ms.p99,
            r.latency_ms.mean,
            r.latency_ms.min,
            r.latency_ms.max,
            recall,
            r.result_count_avg,
            r.result_count_min,
            r.result_count_max,
            r.verified
        ));
        if idx + 1 < results.len() {
            out.push(',');
        }
        out.push('\n');
    }
    out.push_str("  ]\n}\n");
    out
}

struct Args {
    n: usize,
    dims: usize,
    clusters: usize,
    query_count: usize,
    k: usize,
    json_out: Option<String>,
    self_check: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        n: 1000,
        dims: 32,
        clusters: 8,
        query_count: 100,
        k: 10,
        json_out: None,
        self_check: false,
    };
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| -> Result<String, String> {
            iter.next()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match arg.as_str() {
            "--help" | "-h" => {
                println!(
                    "search_features_bench [--n N] [--dims D] [--clusters C] \
                     [--queries Q] [--k K] [--json-out PATH] [--self-check]"
                );
                std::process::exit(0);
            }
            "--n" => {
                args.n = value("--n")?
                    .parse()
                    .map_err(|e| format!("invalid --n: {e}"))?
            }
            "--dims" => {
                args.dims = value("--dims")?
                    .parse()
                    .map_err(|e| format!("invalid --dims: {e}"))?
            }
            "--clusters" => {
                args.clusters = value("--clusters")?
                    .parse()
                    .map_err(|e| format!("invalid --clusters: {e}"))?
            }
            "--queries" => {
                args.query_count = value("--queries")?
                    .parse()
                    .map_err(|e| format!("invalid --queries: {e}"))?
            }
            "--k" => {
                args.k = value("--k")?
                    .parse()
                    .map_err(|e| format!("invalid --k: {e}"))?
            }
            "--json-out" => args.json_out = Some(value("--json-out")?),
            "--self-check" => args.self_check = true,
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    if args.n == 0
        || args.dims == 0
        || args.clusters == 0
        || args.query_count == 0
        || args.k == 0
        || args.k > args.n
    {
        return Err("n, dims, clusters, queries, k must be positive and k <= n".to_string());
    }
    Ok(args)
}

fn self_check() -> Result<(), String> {
    let a = build_docs(64, 8, 4);
    let b = build_docs(64, 8, 4);
    if a.len() != 64 || a != b {
        return Err("dataset generation must be deterministic".to_string());
    }
    let vectors = generate_vectors(64, 8, 4);
    if fnv_f32s(&vectors) != fnv_f32s(&generate_vectors(64, 8, 4)) {
        return Err("vector checksum must be deterministic".to_string());
    }
    if nearest_rank(&[1.0, 2.0, 3.0, 4.0], 50.0) != 2.0
        || nearest_rank(&[1.0, 2.0, 3.0, 4.0], 95.0) != 4.0
    {
        return Err("nearest-rank percentile mismatch".to_string());
    }
    let map: BTreeMap<String, Document> = a.iter().map(|d| (d.id.clone(), d.clone())).collect();
    let mut index = SearchIndex::new(SearchIndexConfig {
        metric: DistanceMetric::L2,
        ..SearchIndexConfig::default()
    })
    .map_err(|e| format!("search index failed: {e:?}"))?;
    for doc in &a {
        index
            .upsert(doc.clone())
            .map_err(|e| format!("upsert failed: {e:?}"))?;
    }
    index
        .rebuild()
        .map_err(|e| format!("rebuild failed: {e:?}"))?;
    let hits = index
        .search(&SearchQuery::new().by_text("quick brown fox").limit(5))
        .map_err(|e| format!("bm25 search failed: {e:?}"))?;
    if hits.len() != 5 {
        return Err(format!("expected 5 bm25 hits, got {}", hits.len()));
    }
    let facets = index
        .facets(None, &[FacetRequest::terms("category", 10)])
        .map_err(|e| format!("facets failed: {e:?}"))?;
    let sum: usize = facets[0].buckets.iter().map(|b| b.count).sum();
    if sum != 64 {
        return Err(format!("facet count sum mismatch: {sum}"));
    }
    let regex = index
        .search_regex(&RegexQuery::new("phoenix[0-9]+").limit(5))
        .map_err(|e| format!("regex failed: {e:?}"))?;
    if regex.len() != 5 {
        return Err(format!("expected 5 regex hits, got {}", regex.len()));
    }
    let center = GeoPoint::new(SF_LAT, SF_LON).map_err(|e| format!("geo failed: {e:?}"))?;
    let geo = Filter::geo_radius("location", center, 20.0)
        .map_err(|e| format!("geo filter failed: {e:?}"))?;
    let hits = index
        .search(&SearchQuery::new().by_text("alpha").filter(geo).limit(5))
        .map_err(|e| format!("geo search failed: {e:?}"))?;
    if hits.len() != 5 {
        return Err(format!("expected 5 geo hits, got {}", hits.len()));
    }
    let query = generate_queries(8, 4, 1).remove(0);
    let hybrid = index
        .search(
            &SearchQuery::new()
                .by_vector(query.clone())
                .by_text("quick brown fox")
                .limit(5),
        )
        .map_err(|e| format!("hybrid search failed: {e:?}"))?;
    if hybrid.len() != 5 {
        return Err(format!("expected 5 hybrid hits, got {}", hybrid.len()));
    }
    let exact = VectorIndex::build(&map, DistanceMetric::L2, &IvfConfig::default())
        .map_err(|e| format!("exact build failed: {e:?}"))?;
    let nearest = exact
        .search(&query, 5, None)
        .map_err(|e| format!("exact search failed: {e:?}"))?;
    if nearest.len() != 5 {
        return Err(format!("expected 5 exact hits, got {}", nearest.len()));
    }
    println!("self-check: OK");
    Ok(())
}

fn run(args: &Args) -> Result<String, String> {
    let docs_vec = build_docs(args.n, args.dims, args.clusters);
    let vectors = generate_vectors(args.n, args.dims, args.clusters);
    let query_vectors = generate_queries(args.dims, args.clusters, args.query_count);
    let dataset_checksum = fnv_f32s(&vectors);
    let queries_checksum = fnv_f32s(&query_vectors);
    let docs: BTreeMap<String, Document> =
        docs_vec.iter().map(|d| (d.id.clone(), d.clone())).collect();

    let mut results = Vec::new();

    let mut index = SearchIndex::new(SearchIndexConfig {
        metric: DistanceMetric::L2,
        ..SearchIndexConfig::default()
    })
    .map_err(|e| format!("create index failed: {e:?}"))?;
    let t0 = Instant::now();
    for doc in &docs_vec {
        index
            .upsert(doc.clone())
            .map_err(|e| format!("upsert failed: {e:?}"))?;
    }
    let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let t0 = Instant::now();
    index
        .rebuild()
        .map_err(|e| format!("rebuild failed: {e:?}"))?;
    let rebuild_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // BM25 full-text.
    let (stats, avg, min, max, mut verified) = measure(args.query_count, |qi| {
        let q = TEXT_QUERIES[qi % TEXT_QUERIES.len()];
        let hits = index
            .search(&SearchQuery::new().by_text(q).limit(args.k))
            .map_err(|e| format!("bm25 search failed: {e:?}"))?;
        let unique: BTreeSet<&str> = hits.iter().map(|h| h.id.as_str()).collect();
        let ok = hits.len() == args.k.min(docs.len())
            && unique.len() == hits.len()
            && hits.iter().all(|h| {
                docs.get(&h.id).is_some_and(|doc| {
                    doc.text
                        .as_deref()
                        .is_some_and(|text| text.to_lowercase().contains(q))
                })
            });
        Ok((hits.len(), ok))
    })?;
    verified &= avg >= args.k as f64;
    results.push(Workload {
        config: "bm25_fulltext",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Selective metadata filter + text.
    let narrow = Filter::and(vec![
        Filter::eq("lang", Value::Text("en".to_string())),
        Filter::lt("price", Value::Int(500)),
    ]);
    let narrow_matches = docs.values().filter(|d| narrow.matches(d)).count();
    let (stats, avg, min, max, verified) = measure(args.query_count, |_| {
        let hits = index
            .search(
                &SearchQuery::new()
                    .by_text("alpha")
                    .filter(narrow.clone())
                    .limit(args.k),
            )
            .map_err(|e| format!("narrow filter search failed: {e:?}"))?;
        let ok = hits.len() == args.k.min(narrow_matches)
            && hits
                .iter()
                .all(|h| docs.get(&h.id).is_some_and(|d| narrow.matches(d)));
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "metadata_filter_narrow",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Broad metadata filter + text (search-first oversample path).
    let broad = Filter::ge("price", Value::Int(100));
    let broad_matches = docs.values().filter(|d| broad.matches(d)).count();
    let (stats, avg, min, max, verified) = measure(args.query_count, |_| {
        let hits = index
            .search(
                &SearchQuery::new()
                    .by_text("alpha")
                    .filter(broad.clone())
                    .limit(args.k),
            )
            .map_err(|e| format!("broad filter search failed: {e:?}"))?;
        let ok = hits.len() == args.k.min(broad_matches)
            && hits
                .iter()
                .all(|h| docs.get(&h.id).is_some_and(|d| broad.matches(d)));
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "metadata_filter_broad",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Facet terms distribution.
    let mut expected_categories: BTreeMap<Value, usize> = BTreeMap::new();
    let mut expected_langs: BTreeMap<Value, usize> = BTreeMap::new();
    for doc in docs.values() {
        if let Some(v) = doc.attributes.get("category") {
            *expected_categories.entry(v.clone()).or_insert(0) += 1;
        }
        if let Some(v) = doc.attributes.get("lang") {
            *expected_langs.entry(v.clone()).or_insert(0) += 1;
        }
    }
    let requests = [
        FacetRequest::terms("category", 10),
        FacetRequest::terms("lang", 10),
    ];
    let (stats, avg, min, max, verified) = measure(args.query_count, |_| {
        let facets = index
            .facets(None, &requests)
            .map_err(|e| format!("facets failed: {e:?}"))?;
        let categories: BTreeMap<Value, usize> = facets[0]
            .buckets
            .iter()
            .map(|b| (b.key.clone(), b.count))
            .collect();
        let langs: BTreeMap<Value, usize> = facets[1]
            .buckets
            .iter()
            .map(|b| (b.key.clone(), b.count))
            .collect();
        let buckets = facets[0].buckets.len() + facets[1].buckets.len();
        let ok = categories == expected_categories && langs == expected_langs;
        Ok((buckets, ok))
    })?;
    results.push(Workload {
        config: "facets_terms",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Regex scan over document text.
    let regex_expected = docs_vec
        .iter()
        .filter(|d| d.text.as_deref().is_some_and(|t| t.contains("phoenix")))
        .count();
    let (stats, avg, min, max, verified) = measure(args.query_count, |_| {
        let hits = index
            .search_regex(&RegexQuery::new("phoenix[0-9]+").limit(args.k))
            .map_err(|e| format!("regex search failed: {e:?}"))?;
        let ok = hits.len() == args.k.min(regex_expected)
            && hits.iter().all(|h| {
                docs.get(&h.id)
                    .and_then(|d| d.text.as_deref())
                    .is_some_and(|t| t.contains("phoenix"))
            });
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "regex",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Geo radius + text.
    let center = GeoPoint::new(SF_LAT, SF_LON).map_err(|e| format!("geo failed: {e:?}"))?;
    let radius = Filter::geo_radius("location", center, 20.0)
        .map_err(|e| format!("geo radius failed: {e:?}"))?;
    let radius_matches = docs.values().filter(|d| radius.matches(d)).count();
    let (stats, avg, min, max, verified) = measure(args.query_count, |_| {
        let hits = index
            .search(
                &SearchQuery::new()
                    .by_text("alpha")
                    .filter(radius.clone())
                    .limit(args.k),
            )
            .map_err(|e| format!("geo radius search failed: {e:?}"))?;
        let ok = hits.len() == args.k.min(radius_matches)
            && hits
                .iter()
                .all(|h| docs.get(&h.id).is_some_and(|d| radius.matches(d)));
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "geo_radius",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    // Geo bounding box + text.
    let min = GeoPoint::new(37.70, -122.50).map_err(|e| format!("geo min failed: {e:?}"))?;
    let max = GeoPoint::new(37.85, -122.35).map_err(|e| format!("geo max failed: {e:?}"))?;
    let bbox =
        Filter::geo_bbox("location", min, max).map_err(|e| format!("geo bbox failed: {e:?}"))?;
    let bbox_matches = docs.values().filter(|d| bbox.matches(d)).count();
    let (stats, avg, min_count, max_count, verified) = measure(args.query_count, |_| {
        let hits = index
            .search(
                &SearchQuery::new()
                    .by_text("alpha")
                    .filter(bbox.clone())
                    .limit(args.k),
            )
            .map_err(|e| format!("geo bbox search failed: {e:?}"))?;
        let ok = hits.len() == args.k.min(bbox_matches)
            && hits
                .iter()
                .all(|h| docs.get(&h.id).is_some_and(|d| bbox.matches(d)));
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "geo_bbox",
        build_ms: 0.0,
        queries: args.query_count,
        latency_ms: stats,
        recall_at_k: None,
        result_count_avg: avg,
        result_count_min: min_count,
        result_count_max: max_count,
        verified,
    });

    // Hybrid fusion (RRF and weighted).
    for (config, method) in [
        ("hybrid_rrf", HybridMethod::Rrf { k: 60.0 }),
        (
            "hybrid_weighted",
            HybridMethod::Weighted {
                vector_weight: 0.5,
                text_weight: 0.5,
            },
        ),
    ] {
        let (stats, avg, min, max, verified) = measure(args.query_count, |qi| {
            let qv = query_vectors[qi % query_vectors.len()].clone();
            let text = TEXT_QUERIES[qi % TEXT_QUERIES.len()];
            let hits = index
                .search(
                    &SearchQuery::new()
                        .by_vector(qv)
                        .by_text(text)
                        .hybrid(method.clone())
                        .limit(args.k),
                )
                .map_err(|e| format!("hybrid search failed: {e:?}"))?;
            let unique: BTreeSet<&str> = hits.iter().map(|h| h.id.as_str()).collect();
            let sorted = hits.windows(2).all(|w| {
                w[0].score > w[1].score || (w[0].score == w[1].score && w[0].id < w[1].id)
            });
            let ok = hits.len() == args.k
                && unique.len() == hits.len()
                && sorted
                && hits.iter().all(|h| {
                    h.score.is_finite() && (h.vector_score.is_some() || h.text_score.is_some())
                });
            Ok((hits.len(), ok))
        })?;
        results.push(Workload {
            config,
            build_ms: 0.0,
            queries: args.query_count,
            latency_ms: stats,
            recall_at_k: None,
            result_count_avg: avg,
            result_count_min: min,
            result_count_max: max,
            verified,
        });
    }

    // Vector exact, IVF, and HNSW on the same deterministic clustered dataset.
    let metric = DistanceMetric::L2;
    let t0 = Instant::now();
    let exact = VectorIndex::build(&docs, metric, &IvfConfig::default())
        .map_err(|e| format!("exact build failed: {e:?}"))?;
    let exact_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut expected: Vec<BTreeSet<String>> = Vec::with_capacity(query_vectors.len());
    let mut exact_latencies = Vec::with_capacity(query_vectors.len());
    let mut exact_ok = true;
    for query in &query_vectors {
        let t0 = Instant::now();
        let hits = exact
            .search(query, args.k, None)
            .map_err(|e| format!("exact search failed: {e:?}"))?;
        exact_latencies.push(t0.elapsed().as_secs_f64() * 1000.0);
        if hits.len() != args.k {
            exact_ok = false;
        }
        expected.push(hits.into_iter().map(|(id, _)| id).collect());
    }
    results.push(Workload {
        config: "vector_exact",
        build_ms: exact_build_ms,
        queries: query_vectors.len(),
        latency_ms: percentile_stats(&exact_latencies),
        recall_at_k: Some(1.0),
        result_count_avg: args.k as f64,
        result_count_min: args.k,
        result_count_max: args.k,
        verified: exact_ok,
    });

    let ivf_config = IvfConfig {
        clusters: Some(0),
        nprobe: IVF_NPROBE,
        rerank: None,
    };
    let t0 = Instant::now();
    let ivf = VectorIndex::build(&docs, metric, &ivf_config)
        .map_err(|e| format!("IVF build failed: {e:?}"))?;
    let ivf_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut found = 0usize;
    let mut total = 0usize;
    let (stats, avg, min, max, verified) = measure(query_vectors.len(), |qi| {
        let hits = ivf
            .search(&query_vectors[qi], args.k, None)
            .map_err(|e| format!("IVF search failed: {e:?}"))?;
        let ok = hits.len() == args.k;
        for (id, _) in &hits {
            if expected[qi].contains(id) {
                found += 1;
            }
            total += 1;
        }
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "vector_ivf",
        build_ms: ivf_build_ms,
        queries: query_vectors.len(),
        latency_ms: stats,
        recall_at_k: Some(found as f64 / total as f64),
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    let hnsw_config = HnswConfig {
        m: HNSW_M,
        ef_construction: HNSW_EF_CONSTRUCTION,
        ef_search: HNSW_EF_SEARCH,
        quantization: Quantization::None,
    };
    let t0 = Instant::now();
    let hnsw = HnswIndex::build(&docs, metric, &hnsw_config)
        .map_err(|e| format!("HNSW build failed: {e:?}"))?;
    let hnsw_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut found = 0usize;
    let mut total = 0usize;
    let (stats, avg, min, max, verified) = measure(query_vectors.len(), |qi| {
        let hits = hnsw
            .search(&query_vectors[qi], args.k, None)
            .map_err(|e| format!("HNSW search failed: {e:?}"))?;
        let ok = hits.len() == args.k;
        for (id, _) in &hits {
            if expected[qi].contains(id) {
                found += 1;
            }
            total += 1;
        }
        Ok((hits.len(), ok))
    })?;
    results.push(Workload {
        config: "vector_hnsw",
        build_ms: hnsw_build_ms,
        queries: query_vectors.len(),
        latency_ms: stats,
        recall_at_k: Some(found as f64 / total as f64),
        result_count_avg: avg,
        result_count_min: min,
        result_count_max: max,
        verified,
    });

    if results.iter().any(|r| !r.verified) {
        let failed: Vec<&str> = results
            .iter()
            .filter(|r| !r.verified)
            .map(|r| r.config)
            .collect();
        return Err(format!("verification failed for: {}", failed.join(", ")));
    }

    Ok(render_json(
        args.n,
        args.dims,
        args.clusters,
        args.query_count,
        args.k,
        dataset_checksum,
        queries_checksum,
        ingest_ms,
        rebuild_ms,
        &results,
    ))
}

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    };
    if args.self_check {
        if let Err(error) = self_check() {
            eprintln!("self-check failed: {error}");
            std::process::exit(1);
        }
        return;
    }
    match run(&args) {
        Ok(json) => {
            if let Some(path) = &args.json_out {
                if let Err(error) = fs::write(path, &json) {
                    eprintln!("error: write {path}: {error}");
                    std::process::exit(1);
                }
            }
            print!("{json}");
        }
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_check_passes() {
        self_check().unwrap();
    }

    #[test]
    fn dataset_is_deterministic_and_has_expected_shape() {
        let docs = build_docs(120, 8, 4);
        assert_eq!(docs.len(), 120);
        assert_eq!(docs[0].id, "doc-0000");
        assert_eq!(docs[119].vector.as_ref().unwrap().len(), 8);
        assert_eq!(
            docs[7].text.as_deref().unwrap().contains("quick brown fox"),
            true
        );
        assert_eq!(docs[11].text.as_deref().unwrap().contains("phoenix"), true);
        assert!(docs == build_docs(120, 8, 4));
        assert_eq!(nearest_rank(&[1.0, 2.0, 3.0, 4.0], 99.0), 4.0);
    }
}
