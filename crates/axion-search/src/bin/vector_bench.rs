//! Deterministic vector-search benchmark for `axion-search`.
//!
//! Compares exact flat search, centroid/IVF approximate search, and the
//! deterministic HNSW-style graph index on the same clustered dataset and
//! queries, reporting build time, per-query latency percentiles, throughput,
//! and recall@k against the exact flat baseline.
//!
//! Usage:
//!   vector_bench [--n 1000] [--dims 32] [--clusters 8] [--queries 100]
//!                [--k 10] [--metric l2|cosine] [--json-out PATH]
//!   vector_bench --self-check

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::time::Instant;

use axion_search::{
    DistanceMetric, Document, HnswConfig, HnswIndex, IvfConfig, Quantization, VectorIndex,
};

const DATASET_SEED: u64 = 0x51a7_0000_1234_5678;
const QUERY_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const HNSW_M: usize = 16;
const HNSW_EF_CONSTRUCTION: usize = 100;
const HNSW_EF_SEARCH: usize = 64;
const IVF_NPROBE: usize = 8;

fn lcg(state: &mut u64) -> f32 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let bits = (*state >> 40) as u32;
    bits as f32 / (1u32 << 24) as f32 - 0.5
}

fn dataset(n: usize, dims: usize, clusters: usize) -> Vec<Vec<f32>> {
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

fn queries(dims: usize, clusters: usize, count: usize) -> Vec<Vec<f32>> {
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

fn documents(vectors: &[Vec<f32>]) -> BTreeMap<String, Document> {
    let mut docs = BTreeMap::new();
    for (i, vector) in vectors.iter().enumerate() {
        let id = format!("doc-{i:04}");
        docs.insert(id.clone(), Document::new(id).with_vector(vector.clone()));
    }
    docs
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

struct ConfigResult {
    config: &'static str,
    build_ms: f64,
    queries: usize,
    k: usize,
    latency_ms: LatencyStats,
    recall_at_k: f64,
    verified: bool,
}

fn run_search(
    config: &'static str,
    build_ms: f64,
    queries: &[Vec<f32>],
    k: usize,
    expected: &[BTreeSet<String>],
    search: &dyn Fn(&[f32], usize) -> Vec<(String, f64)>,
) -> ConfigResult {
    let mut latencies = Vec::with_capacity(queries.len());
    let mut found = 0usize;
    let mut total = 0usize;
    let mut verified = true;
    for (idx, query) in queries.iter().enumerate() {
        let t0 = Instant::now();
        let hits = search(query, k);
        latencies.push(t0.elapsed().as_secs_f64() * 1000.0);
        if hits.len() != k {
            verified = false;
        }
        for (id, _) in &hits {
            if expected[idx].contains(id) {
                found += 1;
            }
            total += 1;
        }
    }
    let stats = percentile_stats(&latencies);
    ConfigResult {
        config,
        build_ms,
        queries: queries.len(),
        k,
        latency_ms: stats,
        recall_at_k: if total == 0 {
            0.0
        } else {
            found as f64 / total as f64
        },
        verified,
    }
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
    metric: &str,
    dataset_checksum: u64,
    queries_checksum: u64,
    results: &[ConfigResult],
) -> String {
    let mut out = String::new();
    out.push_str("{\n");
    out.push_str("  \"engine\": \"axion-search\",\n");
    out.push_str(&format!(
        "  \"parameters\": {{\"n\": {n}, \"dims\": {dims}, \"clusters\": {clusters}, \
         \"queries\": {query_count}, \"k\": {k}, \"metric\": \"{}\", \
         \"ivf_nprobe\": {IVF_NPROBE}, \"ivf_clusters\": \"auto ceil(sqrt(n))\", \
         \"hnsw_m\": {HNSW_M}, \"hnsw_ef_construction\": {HNSW_EF_CONSTRUCTION}, \
         \"hnsw_ef_search\": {HNSW_EF_SEARCH}, \"hnsw_quantization\": \"none\"}},\n",
        json_escape(metric)
    ));
    out.push_str(&format!(
        "  \"dataset_checksum_fnv1a64\": \"{dataset_checksum:016x}\",\n"
    ));
    out.push_str(&format!(
        "  \"queries_checksum_fnv1a64\": \"{queries_checksum:016x}\",\n"
    ));
    out.push_str("  \"results\": [\n");
    for (idx, r) in results.iter().enumerate() {
        out.push_str(&format!(
            "    {{\"config\": \"{}\", \"build_ms\": {:.4}, \"queries\": {}, \"k\": {}, \
             \"ops_per_sec\": {:.2}, \"latency_ms\": {{\"p50\": {:.6}, \"p95\": {:.6}, \
             \"p99\": {:.6}, \"mean\": {:.6}, \"min\": {:.6}, \"max\": {:.6}}}, \
             \"recall_at_k\": {:.6}, \"verified\": {}}}",
            r.config,
            r.build_ms,
            r.queries,
            r.k,
            r.latency_ms.ops_per_sec,
            r.latency_ms.p50,
            r.latency_ms.p95,
            r.latency_ms.p99,
            r.latency_ms.mean,
            r.latency_ms.min,
            r.latency_ms.max,
            r.recall_at_k,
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
    metric: DistanceMetric,
    metric_name: &'static str,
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
        metric: DistanceMetric::L2,
        metric_name: "l2",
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
                    "vector_bench [--n N] [--dims D] [--clusters C] [--queries Q] \
                     [--k K] [--metric l2|cosine] [--json-out PATH] [--self-check]"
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
            "--metric" => {
                let metric = value("--metric")?;
                match metric.as_str() {
                    "l2" => {
                        args.metric = DistanceMetric::L2;
                        args.metric_name = "l2";
                    }
                    "cosine" => {
                        args.metric = DistanceMetric::Cosine;
                        args.metric_name = "cosine";
                    }
                    other => return Err(format!("unsupported metric '{other}' (use l2|cosine)")),
                }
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
    let a = dataset(17, 8, 3);
    let b = dataset(17, 8, 3);
    if a != b {
        return Err("dataset generation must be deterministic".to_string());
    }
    if fnv_f32s(&a) != fnv_f32s(&b) {
        return Err("dataset checksum must be deterministic".to_string());
    }
    let qs = queries(8, 3, 5);
    if qs.len() != 5 || qs.iter().any(|q| q.len() != 8) {
        return Err("query generation shape mismatch".to_string());
    }
    let docs = documents(&a);
    let exact = VectorIndex::build(&docs, DistanceMetric::L2, &IvfConfig::default())
        .map_err(|e| format!("exact build failed: {e:?}"))?;
    let hits = exact
        .search(&qs[0], 3, None)
        .map_err(|e| format!("exact search failed: {e:?}"))?;
    if hits.len() != 3 {
        return Err(format!("expected 3 hits, got {}", hits.len()));
    }
    let sorted = [1.0, 2.0, 3.0, 4.0];
    if nearest_rank(&sorted, 50.0) != 2.0 || nearest_rank(&sorted, 95.0) != 4.0 {
        return Err("nearest-rank percentile mismatch".to_string());
    }
    println!("self-check: OK");
    Ok(())
}

fn run(args: &Args) -> Result<String, String> {
    let vectors = dataset(args.n, args.dims, args.clusters);
    let query_vectors = queries(args.dims, args.clusters, args.query_count);
    let dataset_checksum = fnv_f32s(&vectors);
    let queries_checksum = fnv_f32s(&query_vectors);
    let docs = documents(&vectors);

    let mut results = Vec::new();

    // Exact flat baseline (also supplies recall ground truth).
    let t0 = Instant::now();
    let exact = VectorIndex::build(&docs, args.metric, &IvfConfig::default())
        .map_err(|e| format!("exact build failed: {e:?}"))?;
    let exact_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut expected: Vec<BTreeSet<String>> = Vec::with_capacity(query_vectors.len());
    let mut exact_latencies = Vec::with_capacity(query_vectors.len());
    let mut exact_ok = true;
    for query in &query_vectors {
        let q0 = Instant::now();
        let hits = exact
            .search(query, args.k, None)
            .map_err(|e| format!("exact search failed: {e:?}"))?;
        exact_latencies.push(q0.elapsed().as_secs_f64() * 1000.0);
        if hits.len() != args.k {
            exact_ok = false;
        }
        expected.push(hits.into_iter().map(|(id, _)| id).collect());
    }
    results.push(ConfigResult {
        config: "exact_flat",
        build_ms: exact_build_ms,
        queries: query_vectors.len(),
        k: args.k,
        latency_ms: percentile_stats(&exact_latencies),
        recall_at_k: 1.0,
        verified: exact_ok,
    });

    // Centroid/IVF with automatic sqrt(n) clusters and explicit nprobe.
    let ivf_config = IvfConfig {
        clusters: Some(0),
        nprobe: IVF_NPROBE,
        rerank: None,
    };
    let t0 = Instant::now();
    let ivf = VectorIndex::build(&docs, args.metric, &ivf_config)
        .map_err(|e| format!("IVF build failed: {e:?}"))?;
    let ivf_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    results.push(run_search(
        "ivf_auto_nprobe8",
        ivf_build_ms,
        &query_vectors,
        args.k,
        &expected,
        &|query, k| ivf.search(query, k, None).unwrap_or_default(),
    ));

    // Deterministic HNSW-style graph index with unquantized vectors.
    let hnsw_config = HnswConfig {
        m: HNSW_M,
        ef_construction: HNSW_EF_CONSTRUCTION,
        ef_search: HNSW_EF_SEARCH,
        quantization: Quantization::None,
    };
    let t0 = Instant::now();
    let hnsw = HnswIndex::build(&docs, args.metric, &hnsw_config)
        .map_err(|e| format!("HNSW build failed: {e:?}"))?;
    let hnsw_build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    results.push(run_search(
        "hnsw_m16_ef100_efs64",
        hnsw_build_ms,
        &query_vectors,
        args.k,
        &expected,
        &|query, k| hnsw.search(query, k, None).unwrap_or_default(),
    ));

    let verified = results.iter().all(|r| r.verified);
    let json = render_json(
        args.n,
        args.dims,
        args.clusters,
        args.query_count,
        args.k,
        args.metric_name,
        dataset_checksum,
        queries_checksum,
        &results,
    );
    if !verified {
        return Err(format!("verification failed\n{json}"));
    }
    Ok(json)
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
    fn generation_percentiles_and_exact_search_are_deterministic() {
        assert!(self_check().is_ok());
        let docs = documents(&dataset(64, 8, 4));
        let exact = VectorIndex::build(&docs, DistanceMetric::L2, &IvfConfig::default()).unwrap();
        let query = queries(8, 4, 1).remove(0);
        assert_eq!(exact.search(&query, 5, None).unwrap().len(), 5);
        let sorted = [1.0, 2.0, 3.0, 4.0];
        assert_eq!(nearest_rank(&sorted, 50.0), 2.0);
        assert_eq!(nearest_rank(&sorted, 95.0), 4.0);
        assert_eq!(nearest_rank(&sorted, 99.0), 4.0);
    }
}
