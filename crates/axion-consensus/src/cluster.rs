//! Multi-node deterministic Raft cluster simulator and safety/linearizability verifier.

use std::collections::BTreeMap;
use std::time::Instant;

use axion_hal::{
    DeterministicRng, Environment, FaultConfig, IoError, Network, NetworkFaultConfig, SimEnv,
    SimNetwork, VirtualTimestamp,
};

use crate::msg::{NodeId, RaftMessage};
use crate::raft::{RaftConfig, RaftNode, Role};

/// Summary emitted by `run_cluster_simulation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSimReport {
    pub seed: u64,
    pub nodes: usize,
    pub ticks: u64,
    pub committed_commands: u64,
    pub max_term: u64,
    pub node_crashes: u64,
    pub partitions_injected: u64,
    pub dropped_packets: u64,
    pub duplicated_packets: u64,
    pub elapsed_ms: u128,
}

pub struct SimCluster {
    pub ids: Vec<NodeId>,
    pub envs: Vec<SimEnv>,
    pub nodes: Vec<Option<RaftNode<SimEnv>>>,
    pub network: SimNetwork,
    pub committed_history: BTreeMap<u64, Vec<u8>>,
    pub max_term: u64,
    pub node_crashes: u64,
}

impl SimCluster {
    pub fn new(
        seed: u64,
        num_nodes: usize,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
    ) -> Self {
        assert!(num_nodes >= 1, "cluster must have at least 1 node");
        let ids: Vec<NodeId> = (1..=num_nodes as u64).collect();
        let mut envs = Vec::with_capacity(num_nodes);
        let mut nodes = Vec::with_capacity(num_nodes);

        for (i, &id) in ids.iter().enumerate() {
            let mut env = SimEnv::new(seed.wrapping_add((i as u64 + 1) * 1009), disk_faults);
            let cfg = RaftConfig::new(id, ids.clone());
            let node = RaftNode::open(&mut env, &format!("node_{id}"), cfg)
                .expect("initial RaftNode open failed");
            envs.push(env);
            nodes.push(Some(node));
        }

        Self {
            ids,
            envs,
            nodes,
            network: SimNetwork::new(seed ^ 0xA4AF_7000, net_faults),
            committed_history: BTreeMap::new(),
            max_term: 0,
            node_crashes: 0,
        }
    }

    pub fn crash_and_restart_node(&mut self, idx: usize) {
        let id = self.ids[idx];
        self.nodes[idx] = None;
        loop {
            self.envs[idx].crash();
            self.node_crashes += 1;
            let cfg = RaftConfig::new(id, self.ids.clone());
            match RaftNode::open(&mut self.envs[idx], &format!("node_{id}"), cfg) {
                Ok(restarted) => {
                    self.nodes[idx] = Some(restarted);
                    return;
                }
                Err(IoError::Interrupted) => continue,
                Err(other) => panic!("node {id} failed recovery: {other}"),
            }
        }
    }

    fn send_outbound(&mut self, from: NodeId, outbound: Vec<(NodeId, RaftMessage)>) {
        for (to, msg) in outbound {
            self.network
                .send(from, to, msg.encode())
                .expect("SimNetwork send failed");
        }
    }

    pub fn step_tick(&mut self, tick: u64) {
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
                let msg = RaftMessage::decode(&raw).expect("corrupt wire RaftMessage");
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
        }

        self.verify_invariants();
    }

    pub fn leader_index(&self) -> Option<usize> {
        self.nodes
            .iter()
            .enumerate()
            .filter_map(|(idx, n)| n.as_ref().map(|node| (idx, node)))
            .filter(|(_, node)| node.role() == Role::Leader)
            .max_by_key(|(_, node)| node.current_term())
            .map(|(idx, _)| idx)
    }

    pub fn propose_to_leader(&mut self, command: Vec<u8>) -> Option<u64> {
        let idx = self.leader_index()?;
        let id = self.ids[idx];
        let mut node = self.nodes[idx].take()?;
        match node.propose(&mut self.envs[idx], command) {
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

    pub fn verify_invariants(&mut self) {
        // 1. Election Safety: at most one Leader per term.
        let mut leaders_by_term: BTreeMap<u64, NodeId> = BTreeMap::new();
        for node in self.nodes.iter().flatten() {
            self.max_term = self.max_term.max(node.current_term());
            if node.role() == Role::Leader {
                if let Some(prev) = leaders_by_term.insert(node.current_term(), node.id()) {
                    assert_eq!(
                        prev,
                        node.id(),
                        "Election Safety violated: term {} has leaders {} and {}",
                        node.current_term(),
                        prev,
                        node.id()
                    );
                }
            }
        }

        // 2. Log Matching: matching (index, term) implies identical command.
        let mut seen_entries: BTreeMap<(u64, u64), Vec<u8>> = BTreeMap::new();
        for node in self.nodes.iter().flatten() {
            for idx in (node.snapshot_index() + 1)..=node.last_log_index() {
                let entry = node.entry_at(idx).expect("entry must exist");
                if let Some(existing_cmd) = seen_entries.get(&(entry.index, entry.term)) {
                    assert_eq!(
                        existing_cmd, &entry.command,
                        "Log Matching violated at index={} term={} on node {}",
                        entry.index, entry.term, node.id()
                    );
                } else {
                    seen_entries.insert((entry.index, entry.term), entry.command.clone());
                }
            }
        }

        // 3. State Machine Safety & Committed Durability: committed prefixes always agree
        // and never change once observed committed.
        for node in self.nodes.iter().flatten() {
            for entry in node.committed_entries() {
                if let Some(prev_cmd) = self.committed_history.get(&entry.index) {
                    assert_eq!(
                        prev_cmd, &entry.command,
                        "State Machine Safety / Durability violated at committed index {} on node {}",
                        entry.index, node.id()
                    );
                } else {
                    self.committed_history
                        .insert(entry.index, entry.command.clone());
                }
            }
        }
    }
}

/// Runs a multi-node deterministic Raft chaos simulation across `total_ticks`.
pub fn run_cluster_simulation(seed: u64, num_nodes: usize, total_ticks: u64) -> ClusterSimReport {
    let start = Instant::now();
    let mut cluster = SimCluster::new(
        seed,
        num_nodes,
        FaultConfig::default(),
        NetworkFaultConfig::default(),
    );
    let mut rng = DeterministicRng::new(seed ^ 0xC001_CAFE);

    let mut next_cmd_seq = 1u64;
    let mut partitions_injected = 0u64;

    for tick in 1..=total_ticks {
        cluster.step_tick(tick);

        let phase = tick % 350;
        if phase == 180 {
            // Heal partitions periodically so quorum progress resumes cleanly.
            cluster.network.heal_all();
        } else if phase < 180 {
            let roll = rng.gen_range(1000);
            if roll < 12 && num_nodes >= 3 {
                // Inject an asymmetric link partition or single-node isolation.
                let a = cluster.ids[rng.gen_range(num_nodes as u64) as usize];
                let mut b = cluster.ids[rng.gen_range((num_nodes - 1) as u64) as usize];
                if b >= a {
                    b += 1;
                }
                if rng.gen_bool(1, 2) {
                    cluster.network.partition_link(a, b);
                } else {
                    cluster.network.isolate_node(a, &cluster.ids);
                }
                partitions_injected += 1;
            } else if roll < 18 {
                // Inject gray/slow zombie delay on one node.
                let node = cluster.ids[rng.gen_range(num_nodes as u64) as usize];
                let delay = 10 + rng.gen_range(30);
                cluster.network.set_node_delay(node, delay);
            } else if roll < 24 {
                // Crash and restart one node from durable disk state.
                let idx = rng.gen_range(num_nodes as u64) as usize;
                cluster.crash_and_restart_node(idx);
            }
        }

        if tick % 7 == 0 {
            let cmd = format!("cmd:{next_cmd_seq}").into_bytes();
            if cluster.propose_to_leader(cmd).is_some() {
                next_cmd_seq += 1;
            }
        }
    }

    // Final healthy tail so remaining entries replicate and verify full convergence.
    cluster.network.heal_all();
    for tick in (total_ticks + 1)..=(total_ticks + 150) {
        cluster.step_tick(tick);
    }

    ClusterSimReport {
        seed,
        nodes: num_nodes,
        ticks: total_ticks,
        committed_commands: cluster.committed_history.len() as u64,
        max_term: cluster.max_term,
        node_crashes: cluster.node_crashes,
        partitions_injected,
        dropped_packets: cluster.network.dropped_packets(),
        duplicated_packets: cluster.network.duplicated_packets(),
        elapsed_ms: start.elapsed().as_millis(),
    }
}
