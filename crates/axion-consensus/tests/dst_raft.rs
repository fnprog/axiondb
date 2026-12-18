use axion_consensus::{run_cluster_simulation, SimCluster};
use axion_hal::{FaultConfig, NetworkFaultConfig};

#[test]
fn test_raft_3node_election_and_replication_clean() {
    let mut cluster =
        SimCluster::new(7, 3, FaultConfig::lossless(), NetworkFaultConfig::lossless());

    let mut tick = 1u64;
    while cluster.leader_index().is_none() && tick <= 300 {
        cluster.step_tick(tick);
        tick += 1;
    }
    assert!(cluster.leader_index().is_some(), "cluster failed to elect a leader");

    for i in 1..=20u64 {
        assert!(cluster.propose_to_leader(format!("op:{i}").into_bytes()).is_some());
        for _ in 0..3 {
            cluster.step_tick(tick);
            tick += 1;
        }
    }

    for _ in 0..60 {
        cluster.step_tick(tick);
        tick += 1;
    }

    let first = cluster.nodes[0].as_ref().unwrap().committed_entries().to_vec();
    assert_eq!(first.len(), 20);
    for n in cluster.nodes.iter().flatten() {
        assert_eq!(n.committed_entries(), first.as_slice());
    }
}

#[test]
fn test_raft_5node_asymmetric_partition_and_heal() {
    let mut cluster =
        SimCluster::new(19, 5, FaultConfig::lossless(), NetworkFaultConfig::lossless());

    let mut tick = 1u64;
    while cluster.leader_index().is_none() && tick <= 300 {
        cluster.step_tick(tick);
        tick += 1;
    }
    let old_leader_idx = cluster.leader_index().expect("initial leader required");
    let old_leader_id = cluster.ids[old_leader_idx];
    let old_term = cluster.nodes[old_leader_idx]
        .as_ref()
        .unwrap()
        .current_term();

    for i in 1..=5u64 {
        assert!(cluster.propose_to_leader(format!("pre:{i}").into_bytes()).is_some());
        for _ in 0..5 {
            cluster.step_tick(tick);
            tick += 1;
        }
    }
    for _ in 0..40 {
        cluster.step_tick(tick);
        tick += 1;
    }

    // Isolate the old leader and inject an asymmetric one-way link drop among two followers.
    cluster.network.isolate_node(old_leader_id, &cluster.ids);
    let mut other_ids = cluster
        .ids
        .iter()
        .copied()
        .filter(|&id| id != old_leader_id);
    let f1 = other_ids.next().unwrap();
    let f2 = other_ids.next().unwrap();
    cluster.network.partition_link(f1, f2);

    // Step until a new leader in a strictly higher term is elected in the majority.
    let mut new_leader_idx = None;
    for _ in 0..400 {
        cluster.step_tick(tick);
        tick += 1;
        if let Some(idx) = cluster.leader_index() {
            let term = cluster.nodes[idx].as_ref().unwrap().current_term();
            if idx != old_leader_idx && term > old_term {
                new_leader_idx = Some(idx);
                break;
            }
        }
    }
    assert!(
        new_leader_idx.is_some(),
        "majority failed to elect a new leader under asymmetric link drop"
    );

    for i in 1..=5u64 {
        assert!(cluster.propose_to_leader(format!("post:{i}").into_bytes()).is_some());
        for _ in 0..5 {
            cluster.step_tick(tick);
            tick += 1;
        }
    }

    // Heal all network partitions and verify all 5 nodes converge identically.
    cluster.network.heal_all();
    for _ in 0..120 {
        cluster.step_tick(tick);
        tick += 1;
    }

    let expected = cluster.nodes[new_leader_idx.unwrap()]
        .as_ref()
        .unwrap()
        .committed_entries()
        .to_vec();
    assert_eq!(expected.len(), 10);
    for node in cluster.nodes.iter().flatten() {
        assert_eq!(
            node.committed_entries(),
            expected.as_slice(),
            "node {} failed to converge after partition heal",
            node.id()
        );
    }
}

#[test]
fn test_raft_dst_5node_chaos() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(42);

    let report = run_cluster_simulation(seed, 5, 5_000);
    assert!(
        report.committed_commands > 0,
        "seed {seed}: expected forward progress (committed_commands > 0)"
    );
    assert!(report.node_crashes > 0, "seed {seed}: expected node crashes");
    assert!(
        report.partitions_injected > 0,
        "seed {seed}: expected partitions"
    );
    assert!(
        report.dropped_packets > 0,
        "seed {seed}: expected dropped packets"
    );
}

#[test]
fn test_raft_dst_multi_seed_matrix() {
    for seed in [1u64, 7, 42, 1337, 2026] {
        let report = run_cluster_simulation(seed, 5, 2_000);
        assert!(
            report.committed_commands > 0,
            "seed {seed}: cluster made no forward progress"
        );
    }
}
