use axion_consensus::{NodeId, RaftConfig, RaftMessage, Role};
use axion_db::{KvCommand, ReplicatedKvNode};
use axion_hal::{
    DeterministicRng, Environment, FaultConfig, IoError, Network, NetworkFaultConfig, SimEnv,
    SimNetwork, VirtualTimestamp,
};
use axion_storage::WriteBatch;

struct KvCluster {
    ids: Vec<NodeId>,
    envs: Vec<SimEnv>,
    nodes: Vec<Option<ReplicatedKvNode<SimEnv>>>,
    network: SimNetwork,
    compact_threshold: u64,
    crashes: u64,
    total_compactions: u64,
}

impl KvCluster {
    fn new(
        seed: u64,
        num_nodes: usize,
        compact_threshold: u64,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
    ) -> Self {
        let ids: Vec<NodeId> = (1..=num_nodes as u64).collect();
        let mut envs = Vec::with_capacity(num_nodes);
        let mut nodes = Vec::with_capacity(num_nodes);

        for (i, &id) in ids.iter().enumerate() {
            let mut env = SimEnv::new(seed.wrapping_add((i as u64 + 1) * 1013), disk_faults);
            let cfg = RaftConfig::new(id, ids.clone());
            let node = ReplicatedKvNode::open(
                &mut env,
                &format!("kvnode_{id}"),
                cfg,
                compact_threshold,
            )
            .expect("initial ReplicatedKvNode open failed");
            envs.push(env);
            nodes.push(Some(node));
        }

        Self {
            ids,
            envs,
            nodes,
            network: SimNetwork::new(seed ^ 0xDB00_0001, net_faults),
            compact_threshold,
            crashes: 0,
            total_compactions: 0,
        }
    }

    fn crash_and_restart_node(&mut self, idx: usize) {
        let id = self.ids[idx];
        self.nodes[idx] = None;
        loop {
            self.envs[idx].crash();
            self.crashes += 1;
            let cfg = RaftConfig::new(id, self.ids.clone());
            match ReplicatedKvNode::open(
                &mut self.envs[idx],
                &format!("kvnode_{id}"),
                cfg,
                self.compact_threshold,
            ) {
                Ok(restarted) => {
                    self.nodes[idx] = Some(restarted);
                    return;
                }
                Err(IoError::Interrupted) => continue,
                Err(other) => panic!("node {id} failed restart: {other}"),
            }
        }
    }

    fn send_outbound(&mut self, from: NodeId, outbound: Vec<(NodeId, RaftMessage)>) {
        for (to, msg) in outbound {
            self.network.send(from, to, msg.encode()).unwrap();
        }
    }

    fn step_tick(&mut self, tick: u64) {
        let ts = VirtualTimestamp(tick);
        self.network.set_now(ts);

        for i in 0..self.nodes.len() {
            let delta = ts.0.saturating_sub(self.envs[i].now().0);
            if delta > 0 {
                self.envs[i].advance_time(delta);
            }

            let Some(mut node) = self.nodes[i].take() else {
                continue;
            };
            let id = self.ids[i];

            match node.tick(&mut self.envs[i]) {
                Ok(outbound) => {
                    self.nodes[i] = Some(node);
                    self.send_outbound(id, outbound);
                }
                Err(IoError::Interrupted) => {
                    drop(node);
                    self.crash_and_restart_node(i);
                    continue;
                }
                Err(other) => panic!("node {id} tick error: {other}"),
            }

            while let Some((from, raw)) = self.network.recv(id) {
                let msg = RaftMessage::decode(&raw).unwrap();
                let Some(mut node) = self.nodes[i].take() else {
                    break;
                };
                match node.step(&mut self.envs[i], from, msg) {
                    Ok(outbound) => {
                        self.nodes[i] = Some(node);
                        self.send_outbound(id, outbound);
                    }
                    Err(IoError::Interrupted) => {
                        drop(node);
                        self.crash_and_restart_node(i);
                        break;
                    }
                    Err(other) => panic!("node {id} step error: {other}"),
                }
            }

            if let Some(mut node) = self.nodes[i].take() {
                let prev_compactions = node.compactions();
                match node.apply_committed(&mut self.envs[i]) {
                    Ok(_) => {
                        self.total_compactions += node.compactions() - prev_compactions;
                        self.nodes[i] = Some(node);
                    }
                    Err(IoError::Interrupted) => {
                        drop(node);
                        self.crash_and_restart_node(i);
                    }
                    Err(other) => panic!("node {id} apply_committed error: {other}"),
                }
            }
        }
    }

    fn leader_index(&self) -> Option<usize> {
        self.nodes
            .iter()
            .enumerate()
            .filter_map(|(idx, n)| n.as_ref().map(|node| (idx, node)))
            .filter(|(_, node)| node.raft().role() == Role::Leader)
            .max_by_key(|(_, node)| node.raft().current_term())
            .map(|(idx, _)| idx)
    }

    fn propose_to_leader(&mut self, cmd: KvCommand) -> Option<u64> {
        let idx = self.leader_index()?;
        let id = self.ids[idx];
        let mut node = self.nodes[idx].take()?;
        match node.propose_kv(&mut self.envs[idx], cmd) {
            Ok(res) => {
                self.nodes[idx] = Some(node);
                res
            }
            Err(IoError::Interrupted) => {
                drop(node);
                self.crash_and_restart_node(idx);
                let _ = id;
                None
            }
            Err(other) => panic!("node {id} propose error: {other}"),
        }
    }
}

#[test]
fn test_replicated_kv_install_snapshot_lagging_follower() {
    let mut cluster = KvCluster::new(
        77,
        3,
        20,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );

    let mut tick = 1u64;
    while cluster.leader_index().is_none() && tick <= 300 {
        cluster.step_tick(tick);
        tick += 1;
    }
    assert!(cluster.leader_index().is_some());
    let initial_leader_id = cluster.ids[cluster.leader_index().unwrap()];

    // Isolate a follower completely so it misses all writes and log compactions.
    let lagging_id = cluster
        .ids
        .iter()
        .copied()
        .find(|&id| id != initial_leader_id)
        .unwrap();
    let lagging_idx = (lagging_id - 1) as usize;
    cluster.network.isolate_node(lagging_id, &cluster.ids);

    for i in 1..=45u64 {
        let key = format!("k:{:02}", i % 15).into_bytes();
        let cmd = if i % 7 == 0 {
            KvCommand::Delete { key }
        } else {
            KvCommand::Put {
                key,
                value: format!("val:{i}").into_bytes(),
            }
        };
        assert!(cluster.propose_to_leader(cmd).is_some());
        for _ in 0..4 {
            cluster.step_tick(tick);
            tick += 1;
        }
    }

    for _ in 0..40 {
        cluster.step_tick(tick);
        tick += 1;
    }

    let leader_idx = cluster.leader_index().unwrap();
    let leader_node_dbg = cluster.nodes[leader_idx].as_ref().unwrap();
    let leader_snap_idx = leader_node_dbg.raft().snapshot_index();
    assert!(
        leader_snap_idx >= 40,
        "expected leader {} to compact log past 40, got {} (last_log={}, commit={}, last_applied={})",
        leader_node_dbg.raft().id(),
        leader_snap_idx,
        leader_node_dbg.raft().last_log_index(),
        leader_node_dbg.raft().commit_index(),
        leader_node_dbg.last_applied(),
    );
    assert_eq!(
        cluster.nodes[lagging_idx].as_ref().unwrap().last_applied(),
        0,
        "isolated follower should still be at 0"
    );

    // Reconnect the lagging follower and verify InstallSnapshot brings it to exact convergence.
    cluster.network.heal_all();
    for _ in 0..100 {
        cluster.step_tick(tick);
        tick += 1;
    }

    let leader_node = cluster.nodes[leader_idx].as_ref().unwrap();
    let expected_kv = leader_node.scan(b"\x00", b"\xff").unwrap();
    let expected_applied = leader_node.last_applied();
    assert_eq!(expected_applied, 45);

    for n in cluster.nodes.iter().flatten() {
        assert_eq!(n.last_applied(), expected_applied);
        assert_eq!(n.scan(b"\x00", b"\xff").unwrap(), expected_kv);
    }
    assert!(
        cluster.nodes[lagging_idx]
            .as_ref()
            .unwrap()
            .raft()
            .snapshot_index()
            >= 40,
        "lagging follower should have installed compacted snapshot"
    );
}

fn acct_key(id: usize) -> Vec<u8> {
    format!("acct:{id:02}").into_bytes()
}

fn decode_u64(bytes: &[u8]) -> u64 {
    assert_eq!(bytes.len(), 8);
    u64::from_le_bytes(bytes.try_into().unwrap())
}

fn verify_cluster_balance(cluster: &KvCluster, num_accounts: usize, expected_total: u64) {
    for node in cluster.nodes.iter().flatten() {
        if node.last_applied() == 0 {
            continue;
        }
        let mut total = 0u64;
        for a in 0..num_accounts {
            let raw = node
                .get(&acct_key(a))
                .unwrap()
                .expect("account missing after init");
            total += decode_u64(&raw);
        }
        assert_eq!(
            total, expected_total,
            "node {} balance conservation violated: expected {expected_total}, got {total}",
            node.raft().id()
        );
    }
}

#[test]
fn test_replicated_kv_5node_chaos_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_0205);
    let num_accounts = 8usize;
    let initial_balance = 1_000u64;
    let expected_total = (num_accounts as u64) * initial_balance;

    // Step 1: Elect initial leader and commit initial account balances cleanly.
    let mut cluster = KvCluster::new(
        seed,
        5,
        30,
        FaultConfig::default(),
        NetworkFaultConfig::default(),
    );
    let mut rng = DeterministicRng::new(seed ^ 0x7777_8888);

    let mut tick = 1u64;
    while cluster.leader_index().is_none() && tick <= 500 {
        cluster.step_tick(tick);
        tick += 1;
    }
    assert!(cluster.leader_index().is_some(), "failed initial election");

    let mut init_batch = WriteBatch::new();
    for a in 0..num_accounts {
        init_batch.put(acct_key(a), initial_balance.to_le_bytes());
    }
    let mut init_proposed = false;
    for _ in 0..100 {
        if !init_proposed {
            init_proposed = cluster
                .propose_to_leader(KvCommand::Batch(init_batch.clone()))
                .is_some();
        }
        cluster.step_tick(tick);
        tick += 1;
        if cluster
            .nodes
            .iter()
            .flatten()
            .filter(|n| n.last_applied() >= 1)
            .count()
            >= 3
        {
            break;
        }
    }
    verify_cluster_balance(&cluster, num_accounts, expected_total);

    // Step 2: Run 4,000 ticks of transfers, asymmetric partitions, crashes, and log compactions.
    let mut transfers_proposed = 0u64;
    for offset in 0..4_000u64 {
        let cur_tick = tick + offset;
        cluster.step_tick(cur_tick);
        verify_cluster_balance(&cluster, num_accounts, expected_total);

        let phase = cur_tick % 320;
        if phase == 160 {
            cluster.network.heal_all();
        } else if phase < 160 {
            let roll = rng.gen_range(1000);
            if roll < 10 {
                let a = cluster.ids[rng.gen_range(5) as usize];
                let mut b = cluster.ids[rng.gen_range(4) as usize];
                if b >= a {
                    b += 1;
                }
                if rng.gen_bool(1, 2) {
                    cluster.network.partition_link(a, b);
                } else {
                    cluster.network.isolate_node(a, &cluster.ids);
                }
            } else if roll < 16 {
                let idx = rng.gen_range(5) as usize;
                cluster.crash_and_restart_node(idx);
            }
        }

        if cur_tick % 2 == 0 {
            if let Some(l_idx) = cluster.leader_index() {
                let leader = cluster.nodes[l_idx].as_ref().unwrap();
                // Wait until all entries in the leader's log are applied so absolute
                // balance transfers serialize cleanly without stale read-modify-write races.
                if leader.last_applied() == leader.raft().last_log_index() {
                    let src = rng.gen_range(num_accounts as u64) as usize;
                    let mut dst = rng.gen_range((num_accounts - 1) as u64) as usize;
                    if dst >= src {
                        dst += 1;
                    }
                    if let (Some(src_raw), Some(dst_raw)) =
                        (leader.get(&acct_key(src)).unwrap(), leader.get(&acct_key(dst)).unwrap())
                    {
                        let src_bal = decode_u64(&src_raw);
                        let dst_bal = decode_u64(&dst_raw);
                        if src_bal > 0 {
                            let amount = 1 + rng.gen_range(src_bal);
                            let mut batch = WriteBatch::new();
                            batch.put(acct_key(src), (src_bal - amount).to_le_bytes());
                            batch.put(acct_key(dst), (dst_bal + amount).to_le_bytes());
                            if cluster.propose_to_leader(KvCommand::Batch(batch)).is_some() {
                                transfers_proposed += 1;
                            }
                        }
                    }
                } else if leader
                    .raft()
                    .entry_at(leader.raft().last_log_index())
                    .is_some_and(|e| e.term < leader.raft().current_term())
                {
                    // Raft §5.4.2: propose a no-op mutation in the current term so prior-term
                    // entries can commit and apply without racing absolute balance transfers.
                    let _ = cluster.propose_to_leader(KvCommand::Delete {
                        key: b"__noop".to_vec(),
                    });
                }
            }
        }
    }

    // Step 3: Heal network and verify full convergence across all 5 replicas.
    cluster.network.heal_all();
    let end_tick = tick + 4_000;
    for t in end_tick..(end_tick + 250) {
        cluster.step_tick(t);
    }

    verify_cluster_balance(&cluster, num_accounts, expected_total);

    let leader_idx = cluster.leader_index().expect("expected leader after heal");
    let expected_kv = cluster.nodes[leader_idx]
        .as_ref()
        .unwrap()
        .scan(b"\x00", b"\xff")
        .unwrap();
    let expected_applied = cluster.nodes[leader_idx].as_ref().unwrap().last_applied();

    assert!(
        transfers_proposed > 20,
        "expected > 20 transfers_proposed, got {transfers_proposed} (applied={expected_applied}, compactions={}, crashes={})",
        cluster.total_compactions,
        cluster.crashes
    );
    assert!(
        expected_applied > 20,
        "expected > 20 applied, got {expected_applied} (transfers_proposed={transfers_proposed})"
    );
    assert!(
        cluster.total_compactions > 0,
        "expected Raft log compactions during chaos run"
    );
    assert!(cluster.crashes > 0, "expected node crashes during chaos run");

    let mut canonical_storage: Option<(u64, Vec<u8>)> = None;
    let mut live_nodes = 0usize;
    for node in cluster.nodes.iter().flatten() {
        live_nodes += 1;
        assert_eq!(
            node.last_applied(),
            expected_applied,
            "node {} lagging after heal",
            node.raft().id()
        );
        assert_eq!(
            node.scan(b"\x00", b"\xff").unwrap(),
            expected_kv,
            "node {} KV state diverged",
            node.raft().id()
        );
        let image = node.storage_image_bytes().unwrap();
        if let Some((canonical_id, canonical)) = &canonical_storage {
            assert_eq!(
                &image, canonical,
                "node {} storage image differs byte-for-byte from node {canonical_id}",
                node.raft().id()
            );
        } else {
            canonical_storage = Some((node.raft().id(), image));
        }
    }
    assert_eq!(live_nodes, 5, "all replicas must be recovered after heal");
    assert!(canonical_storage.is_some());
}
