//! Deterministic large-graph benchmark for `axion-graph` (edge example: wall-clock timers
//! only for reporting; graph construction and algorithms remain deterministic).
//!
//! Usage:
//!   cargo run --release -p axion-graph --example graph_bench -- --nodes 10000 --edges 50000

use std::collections::BTreeMap;
use std::time::Instant;

use axion_graph::{
    Direction, Graph, GraphId, NodeFilter, PageRankConfig, TraversalOptions, WeightSpec,
};
use axion_schema::Value;

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn fnv_u64(hash: &mut u64, value: u64) {
    for byte in value.to_le_bytes() {
        *hash ^= byte as u64;
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

fn default_args() -> (usize, usize, u64, usize) {
    (10_000, 50_000, 42, 5)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (mut nodes, mut edges, mut seed, mut start) = default_args();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--nodes" => {
                nodes = args[i + 1].parse().expect("nodes");
                i += 2;
            }
            "--edges" => {
                edges = args[i + 1].parse().expect("edges");
                i += 2;
            }
            "--seed" => {
                seed = args[i + 1].parse().expect("seed");
                i += 2;
            }
            "--start" => {
                start = args[i + 1].parse().expect("start");
                i += 2;
            }
            other => panic!("unknown argument {other}"),
        }
    }
    assert!(nodes >= 2, "need at least 2 nodes");
    assert!(edges >= nodes, "need at least nodes ring edges");
    let start = start % nodes;

    let mut graph = Graph::new();
    let t = Instant::now();
    for id in 0..nodes {
        let mut props = BTreeMap::new();
        props.insert("id".to_string(), Value::Int(id as i64));
        props.insert("group".to_string(), Value::Int((id % 7) as i64));
        graph
            .add_node(id as i64, if id % 5 == 0 { "Hub" } else { "Node" }, props)
            .expect("add node");
    }
    let build_nodes_ms = ms(t);

    let mut rng = seed;
    let mut edge_count = 0usize;
    let t = Instant::now();
    for id in 0..nodes {
        let from = id as i64;
        let to = ((id + 1) % nodes) as i64;
        let label = if id % 3 == 0 { "W" } else { "R" };
        let mut props = BTreeMap::new();
        props.insert("w".to_string(), Value::Float(1.0 + (id % 4) as f64));
        graph
            .add_edge(format!("e{edge_count}"), label, from, to, props)
            .expect("add ring edge");
        edge_count += 1;
    }
    while edge_count < edges {
        let from = (splitmix64(&mut rng) % nodes as u64) as i64;
        let to = (splitmix64(&mut rng) % nodes as u64) as i64;
        let label = if edge_count % 3 == 0 { "W" } else { "R" };
        let mut props = BTreeMap::new();
        props.insert(
            "w".to_string(),
            Value::Float(1.0 + (splitmix64(&mut rng) % 5) as f64),
        );
        graph
            .add_edge(format!("e{edge_count}"), label, from, to, props)
            .expect("add random edge");
        edge_count += 1;
    }
    let build_edges_ms = ms(t);

    let mut checksum = 0xcbf2_9ce4_8422_2325u64;

    let t = Instant::now();
    graph.rebuild_indices();
    let index_ms = ms(t);
    checksum ^= graph.stats().node_count as u64;

    let start_id = GraphId::Int(start as i64);
    let target_id = GraphId::Int(((start + nodes / 2) % nodes) as i64);

    let t = Instant::now();
    let neighbors = graph
        .neighbors(&start_id, Direction::Out, None, None, None)
        .expect("neighbors");
    let neighbors_ms = ms(t);
    fnv_u64(&mut checksum, neighbors.len() as u64);

    let t = Instant::now();
    let bfs = graph
        .bfs(&start_id, &TraversalOptions::new(4))
        .expect("bfs");
    let bfs_ms = ms(t);
    fnv_u64(&mut checksum, bfs.nodes.len() as u64);

    let t = Instant::now();
    let dfs = graph
        .dfs(&start_id, &TraversalOptions::new(4))
        .expect("dfs");
    let dfs_ms = ms(t);
    fnv_u64(&mut checksum, dfs.nodes.len() as u64);

    let t = Instant::now();
    let sp = graph
        .shortest_path(&start_id, &target_id, None, None)
        .expect("shortest path");
    let shortest_ms = ms(t);
    fnv_u64(&mut checksum, sp.as_ref().map_or(u64::MAX, |p| p.edges.len() as u64));

    let t = Instant::now();
    let wsp = graph
        .shortest_path_weighted(
            &start_id,
            &target_id,
            None,
            None,
            &WeightSpec::property("w").with_default(1.0),
        )
        .expect("weighted shortest path");
    let weighted_ms = ms(t);
    fnv_u64(
        &mut checksum,
        wsp.as_ref().map_or(u64::MAX, |p| p.cost.to_bits()),
    );

    let t = Instant::now();
    let weak = graph.weak_components(None).expect("weak components");
    let weak_ms = ms(t);
    fnv_u64(&mut checksum, weak.len() as u64);

    let t = Instant::now();
    let strong = graph.strong_components(None).expect("strong components");
    let strong_ms = ms(t);
    fnv_u64(&mut checksum, strong.len() as u64);

    let t = Instant::now();
    let ranks = graph
        .page_rank(&PageRankConfig::default(), None, None)
        .expect("pagerank");
    let pagerank_ms = ms(t);
    fnv_u64(&mut checksum, ranks.len() as u64);
    if let Some((_, score)) = ranks.first() {
        fnv_u64(&mut checksum, score.to_bits());
    }

    let t = Instant::now();
    let triangles = graph.triangle_count(None).expect("triangles");
    let triangles_ms = ms(t);
    fnv_u64(&mut checksum, triangles);

    let t = Instant::now();
    let bytes = graph.encode_snapshot();
    let decoded = Graph::decode_snapshot(&bytes).expect("decode snapshot");
    let snapshot_ms = ms(t);
    fnv_u64(&mut checksum, bytes.len() as u64);
    fnv_u64(&mut checksum, decoded.node_count() as u64);

    // Incremental mutation + lazy reindex correctness/timing.
    let t = Instant::now();
    let mut mutated = decoded;
    let removed = mutated
        .delete_node_cascade(&start_id)
        .expect("cascade delete");
    mutated
        .add_node(start_id.clone(), "Reinserted", BTreeMap::new())
        .expect("reinsert");
    let after = mutated.neighbors(&start_id, Direction::Out, None, None, None);
    let reindex_ms = ms(t);
    fnv_u64(&mut checksum, removed.1.len() as u64);
    fnv_u64(&mut checksum, after.as_ref().map_or(0, |v| v.len()) as u64);

    // Verify filtered traversal determinism on a label subset.
    let t = Instant::now();
    let hubs = graph
        .bfs(
            &start_id,
            &TraversalOptions::new(2).with_node_filter(NodeFilter::label("Hub")),
        )
        .expect("filtered bfs");
    let filtered_ms = ms(t);
    fnv_u64(&mut checksum, hubs.nodes.len() as u64);

    println!("graph nodes={nodes} edges={edges} seed={seed} start={start}");
    println!("build_nodes_ms={build_nodes_ms:.3}");
    println!("build_edges_ms={build_edges_ms:.3}");
    println!("index_build_ms={index_ms:.3}");
    println!("neighbors_ms={neighbors_ms:.3} count={}", neighbors.len());
    println!("bfs_ms={bfs_ms:.3} visited={}", bfs.nodes.len());
    println!("dfs_ms={dfs_ms:.3} visited={}", dfs.nodes.len());
    println!(
        "shortest_path_ms={shortest_ms:.3} hops={}",
        sp.as_ref().map_or(0, |p| p.edges.len())
    );
    println!(
        "shortest_path_weighted_ms={weighted_ms:.3} cost={}",
        wsp.as_ref().map_or(0.0, |p| p.cost)
    );
    println!("weak_components_ms={weak_ms:.3} count={}", weak.len());
    println!("strong_components_ms={strong_ms:.3} count={}", strong.len());
    println!("pagerank_ms={pagerank_ms:.3} top={}", ranks.first().map_or(0.0, |p| p.1));
    println!("triangle_count_ms={triangles_ms:.3} count={triangles}");
    println!("snapshot_encode_decode_ms={snapshot_ms:.3} bytes={}", bytes.len());
    println!("mutation_reindex_ms={reindex_ms:.3}");
    println!("filtered_bfs_ms={filtered_ms:.3} visited={}", hubs.nodes.len());
    println!("checksum={checksum:016x}");
}
