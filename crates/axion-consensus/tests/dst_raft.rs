use axion_consensus::{
    run_cluster_liveness_simulation, run_cluster_simulation, RaftConfig, RaftNode, SimCluster,
};
use axion_hal::{Environment, FaultConfig, NetworkFaultConfig, SimEnv, StorageFile};

fn corrupt_wal_command(env: &mut SimEnv, path: &str, needle: &[u8]) -> usize {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    file.read_exact_at(0, &mut buf).unwrap();
    drop(file);
    let offset = buf
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("needle not found in Raft WAL");
    env.corrupt_byte(path, offset).unwrap();
    offset
}

fn elect_leader_and_replicate(cluster: &mut SimCluster, commands: u64) -> (usize, u64) {
    let mut tick = 1u64;
    while cluster.leader_index().is_none() && tick <= 300 {
        cluster.step_tick(tick);
        tick += 1;
    }
    let leader_idx = cluster.leader_index().expect("leader required");
    for i in 1..=commands {
        assert!(cluster
            .propose_to_leader(format!("op:{i}").into_bytes())
            .is_some());
        for _ in 0..4 {
            cluster.step_tick(tick);
            tick += 1;
        }
    }
    for _ in 0..40 {
        cluster.step_tick(tick);
        tick += 1;
    }
    (leader_idx, tick)
}

#[test]
fn test_corrupt_follower_wal_is_repaired_from_leader() {
    let mut cluster =
        SimCluster::new(101, 3, FaultConfig::lossless(), NetworkFaultConfig::lossless());
    let (leader_idx, mut tick) = elect_leader_and_replicate(&mut cluster, 5);
    let follower_idx = (0..cluster.ids.len())
        .find(|&idx| idx != leader_idx)
        .unwrap();
    let follower_id = cluster.ids[follower_idx];
    let wal_path = format!("node_{follower_id}.raft_wal.{:016x}", 1u64);

    cluster.nodes[follower_idx] = None;
    cluster.envs[follower_idx].crash();
    corrupt_wal_command(&mut cluster.envs[follower_idx], &wal_path, b"op:3");

    let cfg = RaftConfig::new(follower_id, cluster.ids.clone());
    let restarted = RaftNode::open(
        &mut cluster.envs[follower_idx],
        &format!("node_{follower_id}"),
        cfg,
    )
    .unwrap();
    assert!(
        restarted.needs_log_repair(),
        "corrupted WAL entry must mark the replica for repair"
    );
    assert!(
        restarted.last_log_index() < 5,
        "corrupted suffix must not be trusted before repair"
    );
    cluster.nodes[follower_idx] = Some(restarted);

    for _ in 0..120 {
        cluster.step_tick(tick);
        tick += 1;
    }

    let repaired = cluster.nodes[follower_idx].as_ref().unwrap();
    assert!(!repaired.needs_log_repair());
    assert!(repaired.repairs_completed() >= 1);
    assert!(repaired.repaired_entries() >= 1);
    let leader = cluster.nodes[leader_idx].as_ref().unwrap();
    for index in 1..=5u64 {
        assert_eq!(repaired.entry_at(index), leader.entry_at(index));
    }
    assert_eq!(repaired.committed_entries(), leader.committed_entries());
}

#[test]
fn test_corrupt_leader_wal_is_repaired_after_new_election() {
    let mut cluster =
        SimCluster::new(102, 3, FaultConfig::lossless(), NetworkFaultConfig::lossless());
    let (old_leader_idx, mut tick) = elect_leader_and_replicate(&mut cluster, 5);
    let old_leader_id = cluster.ids[old_leader_idx];
    let wal_path = format!("node_{old_leader_id}.raft_wal.{:016x}", 1u64);

    cluster.nodes[old_leader_idx] = None;
    cluster.envs[old_leader_idx].crash();
    corrupt_wal_command(&mut cluster.envs[old_leader_idx], &wal_path, b"op:3");

    let cfg = RaftConfig::new(old_leader_id, cluster.ids.clone());
    let restarted = RaftNode::open(
        &mut cluster.envs[old_leader_idx],
        &format!("node_{old_leader_id}"),
        cfg,
    )
    .unwrap();
    assert!(restarted.needs_log_repair());
    cluster.nodes[old_leader_idx] = Some(restarted);

    let mut new_leader_idx = None;
    for _ in 0..300 {
        cluster.step_tick(tick);
        tick += 1;
        if let Some(idx) = cluster.leader_index() {
            if idx != old_leader_idx {
                new_leader_idx = Some(idx);
                break;
            }
        }
    }
    let new_leader_idx = new_leader_idx.expect("healthy majority must elect a new leader");
    assert_ne!(new_leader_idx, old_leader_idx);

    for _ in 0..120 {
        cluster.step_tick(tick);
        tick += 1;
    }
    let repaired = cluster.nodes[old_leader_idx].as_ref().unwrap();
    assert!(!repaired.needs_log_repair());
    assert!(repaired.repairs_completed() >= 1);
    let leader = cluster.nodes[new_leader_idx].as_ref().unwrap();
    assert_eq!(repaired.committed_entries(), leader.committed_entries());
    for index in 1..=5u64 {
        assert_eq!(repaired.entry_at(index), leader.entry_at(index));
    }
}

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
    assert_eq!(report.simulated_ticks, 5_000 + 150);
    assert!(report.time_acceleration > 0.0);
    assert!(report.elapsed_us > 0);
}

#[test]
fn test_raft_liveness_with_permanent_faults_outside_core_quorum() {
    for seed in [3u64, 11, 42, 2026] {
        let report = run_cluster_liveness_simulation(seed, 5, 600);
        assert_eq!(report.core_quorum, 3);
        assert_eq!(report.permanent_faults, 2);
        assert!(
            report.liveness_achieved,
            "seed {seed}: core quorum failed liveness: proposed={} committed={}",
            report.proposed_commands, report.committed_commands
        );
        assert!(report.committed_commands > 0);
        assert_eq!(report.committed_commands, report.proposed_commands);
        assert!(report.time_acceleration > 0.0);
    }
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
