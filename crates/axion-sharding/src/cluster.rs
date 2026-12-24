//! Multi-Raft sharded cluster simulator with deterministic routing, faults, and
//! two-phase-commit cross-shard transactions.

use std::collections::BTreeMap;

use axion_consensus::{NodeId, RaftConfig, RaftMessage, Role};
use axion_db::{KvCommand, ReplicatedKvNode};
use axion_hal::{
    DeterministicRng, Environment, FaultConfig, IoError, Network, NetworkFaultConfig, SimEnv,
    SimNetwork, VirtualTimestamp,
};
use axion_storage::{BatchOp, WriteBatch};

use crate::reshard::PendingReshard;
use crate::router::ShardRouter;
use crate::routing::RoutingTable;

/// Result of a cross-shard 2PC transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionOutcome {
    pub txn_id: u64,
    pub shards: Vec<usize>,
    pub commit_indices: Vec<u64>,
}

/// Deterministic multi-Raft cluster partitioned into independent shard groups.
pub struct ShardedCluster {
    pub shard_count: usize,
    pub replication_factor: usize,
    pub router: ShardRouter,
    pub shard_ids: Vec<Vec<NodeId>>,
    pub node_ids: Vec<NodeId>,
    pub node_shard: Vec<usize>,
    pub node_replica: Vec<usize>,
    pub envs: Vec<SimEnv>,
    pub nodes: Vec<Option<ReplicatedKvNode<SimEnv>>>,
    pub network: SimNetwork,
    pub tick: u64,
    pub compact_threshold: u64,
    pub crashes: u64,
    pub total_compactions: u64,
    pub next_txn_id: u64,
    pub next_cmd_seq: u64,
    /// Versioned token-range routing table; `None` preserves modulo-CRC routing.
    pub routing: Option<RoutingTable>,
    /// In-flight resharding operation, persisted through `reshard_env`.
    pub pending_reshard: Option<PendingReshard>,
    pub next_reshard_op_id: u64,
    /// Dedicated durable metadata environment for routing tables and reshard progress.
    pub reshard_env: SimEnv,
    pub reshard_ops_completed: u64,
    pub dual_writes: u64,
    /// Per-node tick of the last accepted leader heartbeat/AppendEntries.
    pub last_leader_contact: Vec<u64>,
    pub follower_lease_ticks: u64,
    pub follower_reads_served: u64,
    pub follower_reads_rejected: u64,
}

impl ShardedCluster {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        seed: u64,
        shard_count: usize,
        replication_factor: usize,
        compact_threshold: u64,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
    ) -> Self {
        assert!(shard_count >= 1, "at least one shard is required");
        assert!(replication_factor >= 1, "at least one replica per shard is required");
        let router = ShardRouter::new(shard_count as u32);

        let mut shard_ids: Vec<Vec<NodeId>> = Vec::with_capacity(shard_count);
        let mut next_id = 1u64;
        for _ in 0..shard_count {
            let mut ids = Vec::with_capacity(replication_factor);
            for _ in 0..replication_factor {
                ids.push(next_id);
                next_id += 1;
            }
            shard_ids.push(ids);
        }

        let mut node_ids = Vec::new();
        let mut node_shard = Vec::new();
        let mut node_replica = Vec::new();
        let mut envs = Vec::new();
        let mut nodes = Vec::new();
        for shard in 0..shard_count {
            for replica in 0..replication_factor {
                let id = shard_ids[shard][replica];
                let mut env = SimEnv::new(
                    seed.wrapping_add((id as u64).wrapping_mul(1013)),
                    disk_faults,
                );
                let cfg = RaftConfig::new(id, shard_ids[shard].clone());
                let node = ReplicatedKvNode::open(
                    &mut env,
                    &format!("shard{shard}_node{replica}"),
                    cfg,
                    compact_threshold,
                )
                .expect("initial sharded node open failed");
                node_ids.push(id);
                node_shard.push(shard);
                node_replica.push(replica);
                envs.push(env);
                nodes.push(Some(node));
            }
        }

        let total_nodes = node_ids.len();
        Self {
            shard_count,
            replication_factor,
            router,
            shard_ids,
            node_ids,
            node_shard,
            node_replica,
            envs,
            nodes,
            network: SimNetwork::new(seed ^ 0x5A4D_0001, net_faults),
            tick: 0,
            compact_threshold,
            crashes: 0,
            total_compactions: 0,
            next_txn_id: 1,
            next_cmd_seq: 1,
            routing: None,
            pending_reshard: None,
            next_reshard_op_id: 1,
            reshard_env: SimEnv::new(seed ^ 0x5A4D_0002, FaultConfig::lossless()),
            reshard_ops_completed: 0,
            dual_writes: 0,
            last_leader_contact: vec![0; total_nodes],
            follower_lease_ticks: 60,
            follower_reads_served: 0,
            follower_reads_rejected: 0,
        }
    }

    fn flat_index(&self, shard: usize, replica: usize) -> usize {
        shard * self.replication_factor + replica
    }

    pub fn node_id(&self, shard: usize, replica: usize) -> NodeId {
        self.shard_ids[shard][replica]
    }

    pub fn all_node_ids(&self) -> Vec<NodeId> {
        self.shard_ids.iter().flatten().copied().collect()
    }

    pub fn replica_node(&self, shard: usize, replica: usize) -> Option<&ReplicatedKvNode<SimEnv>> {
        self.nodes[self.flat_index(shard, replica)].as_ref()
    }

    pub fn shard_leader_replica(&self, shard: usize) -> Option<usize> {
        let mut best: Option<(usize, u64)> = None;
        for replica in 0..self.replication_factor {
            let Some(node) = self.nodes[self.flat_index(shard, replica)].as_ref() else {
                continue;
            };
            if node.raft().role() == Role::Leader {
                let term = node.raft().current_term();
                if best.map_or(true, |(_, best_term)| term > best_term) {
                    best = Some((replica, term));
                }
            }
        }
        best.map(|(replica, _)| replica)
    }

    pub fn leader_node(&self, shard: usize) -> Option<&ReplicatedKvNode<SimEnv>> {
        let replica = self.shard_leader_replica(shard)?;
        self.replica_node(shard, replica)
    }

    fn send_outbound(&mut self, from: NodeId, outbound: Vec<(NodeId, RaftMessage)>) {
        for (to, msg) in outbound {
            self.network
                .send(from, to, msg.encode())
                .expect("SimNetwork send failed");
        }
    }

    fn restart_flat(&mut self, flat_idx: usize) {
        let shard = self.node_shard[flat_idx];
        let replica = self.node_replica[flat_idx];
        let id = self.node_ids[flat_idx];
        let peers = self.shard_ids[shard].clone();
        let prefix = format!("shard{shard}_node{replica}");
        self.nodes[flat_idx] = None;
        self.last_leader_contact[flat_idx] = 0;
        loop {
            self.envs[flat_idx].crash();
            self.crashes += 1;
            let cfg = RaftConfig::new(id, peers.clone());
            match ReplicatedKvNode::open(
                &mut self.envs[flat_idx],
                &prefix,
                cfg,
                self.compact_threshold,
            ) {
                Ok(restarted) => {
                    self.nodes[flat_idx] = Some(restarted);
                    return;
                }
                Err(IoError::Interrupted) => continue,
                Err(other) => panic!("shard {shard} node {id} failed restart: {other}"),
            }
        }
    }

    pub fn crash_and_restart_node(&mut self, shard: usize, replica: usize) {
        let idx = self.flat_index(shard, replica);
        self.restart_flat(idx);
    }

    /// Advances all shard groups by one deterministic simulation tick.
    pub fn step_tick(&mut self) {
        self.tick += 1;
        let ts = VirtualTimestamp(self.tick);
        self.network.set_now(ts);

        let total_nodes = self.nodes.len();
        for idx in 0..total_nodes {
            let delta = ts.0.saturating_sub(self.envs[idx].now().0);
            if delta > 0 {
                self.envs[idx].advance_time(delta);
            }

            let Some(mut node) = self.nodes[idx].take() else {
                continue;
            };
            let id = self.node_ids[idx];

            match node.tick(&mut self.envs[idx]) {
                Ok(outbound) => {
                    self.nodes[idx] = Some(node);
                    self.send_outbound(id, outbound);
                }
                Err(IoError::Interrupted) => {
                    drop(node);
                    self.restart_flat(idx);
                    continue;
                }
                Err(other) => panic!("node {id} tick error: {other}"),
            }

            while let Some((from, raw)) = self.network.recv(id) {
                let msg = RaftMessage::decode(&raw).expect("corrupt wire RaftMessage");
                let msg_term = msg.term();
                let leader_bearing = matches!(
                    msg,
                    RaftMessage::AppendEntries { .. } | RaftMessage::InstallSnapshot { .. }
                );
                let from_shard = self
                    .node_ids
                    .iter()
                    .position(|&candidate| candidate == from)
                    .map(|from_idx| self.node_shard[from_idx]);
                let Some(mut node) = self.nodes[idx].take() else {
                    break;
                };
                match node.step(&mut self.envs[idx], from, msg) {
                    Ok(outbound) => {
                        if leader_bearing
                            && from_shard == Some(self.node_shard[idx])
                            && node.raft().role() != Role::Leader
                            && node.raft().current_term() >= msg_term
                        {
                            self.last_leader_contact[idx] = self.tick;
                        }
                        self.nodes[idx] = Some(node);
                        self.send_outbound(id, outbound);
                    }
                    Err(IoError::Interrupted) => {
                        drop(node);
                        self.restart_flat(idx);
                        break;
                    }
                    Err(other) => panic!("node {id} step error: {other}"),
                }
            }

            if let Some(mut node) = self.nodes[idx].take() {
                let prev_compactions = node.compactions();
                match node.apply_committed(&mut self.envs[idx]) {
                    Ok(_) => {
                        self.total_compactions += node.compactions() - prev_compactions;
                        self.nodes[idx] = Some(node);
                    }
                    Err(IoError::Interrupted) => {
                        drop(node);
                        self.restart_flat(idx);
                    }
                    Err(other) => panic!("node {id} apply_committed error: {other}"),
                }
            }
        }
    }

    pub fn step_ticks(&mut self, count: u64) {
        for _ in 0..count {
            self.step_tick();
        }
    }

    pub fn wait_for_all_leaders(&mut self, max_ticks: u64) -> Result<(), String> {
        let deadline = self.tick + max_ticks;
        loop {
            if (0..self.shard_count)
                .all(|shard| self.shard_leader_replica(shard).is_some())
            {
                return Ok(());
            }
            if self.tick >= deadline {
                return Err(format!(
                    "timed out waiting for leaders on all {} shards",
                    self.shard_count
                ));
            }
            self.step_tick();
        }
    }

    pub fn propose_to_shard(&mut self, shard: usize, cmd: KvCommand) -> Option<u64> {
        let replica = self.shard_leader_replica(shard)?;
        let idx = self.flat_index(shard, replica);
        let id = self.node_ids[idx];
        let mut node = self.nodes[idx].take()?;
        let result = node.propose_kv(&mut self.envs[idx], cmd);
        match result {
            Ok(res) => {
                self.nodes[idx] = Some(node);
                res
            }
            Err(IoError::Interrupted) => {
                drop(node);
                self.restart_flat(idx);
                None
            }
            Err(other) => panic!("shard {shard} node {id} propose error: {other}"),
        }
    }

    fn propose_with_deadline(
        &mut self,
        shard: usize,
        cmd: KvCommand,
        deadline: u64,
    ) -> Result<u64, String> {
        loop {
            if let Some(index) = self.propose_to_shard(shard, cmd.clone()) {
                return Ok(index);
            }
            if self.tick >= deadline {
                return Err(format!("timed out proposing to shard {shard}"));
            }
            self.step_tick();
        }
    }

    pub fn wait_until_applied(
        &mut self,
        targets: &BTreeMap<usize, u64>,
        max_ticks: u64,
    ) -> Result<(), String> {
        let deadline = self.tick + max_ticks;
        loop {
            let mut all_applied = true;
            for (&shard, &target) in targets {
                let Some(node) = self.leader_node(shard) else {
                    all_applied = false;
                    break;
                };
                if node.raft().commit_index() < target || node.last_applied() < target {
                    all_applied = false;
                    break;
                }
            }
            if all_applied {
                return Ok(());
            }
            if self.tick >= deadline {
                return Err(format!(
                    "timed out waiting for shard log indices to apply: {targets:?}"
                ));
            }
            self.step_tick();
        }
    }

    pub fn shard_for_key_current(&self, key: &[u8]) -> usize {
        match &self.routing {
            Some(table) => table.shard_for_key(key),
            None => self.router.shard_for_key(key),
        }
    }

    fn pending_dual_write_dest(&self, key: &[u8]) -> Option<usize> {
        let table = self.routing.as_ref()?;
        let pending = self.pending_reshard.as_ref()?;
        if !pending.dual_write_active() || !pending.affects_key(key) {
            return None;
        }
        let owner = table.shard_for_key(key);
        if pending.dest == owner {
            None
        } else {
            Some(pending.dest)
        }
    }

    pub fn put_routed(&mut self, key: Vec<u8>, value: Vec<u8>) -> Option<u64> {
        let shard = self.shard_for_key_current(&key);
        let primary = self.propose_to_shard(
            shard,
            KvCommand::Put {
                key: key.clone(),
                value: value.clone(),
            },
        );
        if primary.is_some() {
            if let Some(dest) = self.pending_dual_write_dest(&key) {
                if self
                    .propose_to_shard(dest, KvCommand::Put { key, value })
                    .is_some()
                {
                    self.dual_writes += 1;
                }
            }
        }
        primary
    }

    pub fn delete_routed(&mut self, key: Vec<u8>) -> Option<u64> {
        let shard = self.shard_for_key_current(&key);
        let primary = self
            .propose_to_shard(shard, KvCommand::Delete { key: key.clone() });
        if primary.is_some() {
            if let Some(dest) = self.pending_dual_write_dest(&key) {
                if self
                    .propose_to_shard(dest, KvCommand::Delete { key })
                    .is_some()
                {
                    self.dual_writes += 1;
                }
            }
        }
        primary
    }

    pub fn get_routed(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let shard = self.shard_for_key_current(key);
        let node = self
            .leader_node(shard)
            .ok_or_else(|| format!("shard {shard} has no leader"))?;
        node.get(key).map_err(|e| e.to_string())
    }

    pub fn scan_routed(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let routing = self.routing.clone();
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for shard in 0..self.shard_count {
            let node = self
                .leader_node(shard)
                .ok_or_else(|| format!("shard {shard} has no leader"))?;
            for (key, value) in node.scan(start, end).map_err(|e| e.to_string())? {
                let routed = match &routing {
                    Some(table) => table.shard_for_key(&key),
                    None => self.router.shard_for_key(&key),
                };
                if routed != shard {
                    if routing.is_none() {
                        return Err(format!(
                            "key routed to shard {routed} found on shard {shard}"
                        ));
                    }
                    // Stale copy left on an old owner after cutover; routing table wins.
                    continue;
                }
                merged.insert(key, value);
            }
        }
        Ok(merged.into_iter().collect())
    }

    fn partition_batch_current(&self, batch: &WriteBatch) -> BTreeMap<usize, WriteBatch> {
        let Some(table) = &self.routing else {
            return self.router.partition_batch(batch);
        };
        let mut partitions = table.partition_batch(batch);
        let Some(pending) = &self.pending_reshard else {
            return partitions;
        };
        if !pending.dual_write_active() {
            return partitions;
        }
        for op in batch.ops() {
            let key = match op {
                BatchOp::Put { key, .. } | BatchOp::Delete { key } => key,
                BatchOp::DeleteRange { .. } => continue,
            };
            if !pending.affects_key(key) {
                continue;
            }
            let owner = table.shard_for_key(key);
            if owner == pending.dest {
                continue;
            }
            let dest_batch = partitions.entry(pending.dest).or_default();
            match op {
                BatchOp::Put { key, value } => dest_batch.put(key.clone(), value.clone()),
                BatchOp::Delete { key } => dest_batch.delete(key.clone()),
                BatchOp::DeleteRange { .. } => unreachable!("range delete broadcast by partition"),
            }
        }
        partitions
    }

    fn abort_transaction(&mut self, txn_id: u64, shards: &[usize]) {
        for &shard in shards {
            let _ = self.propose_to_shard(shard, KvCommand::TxnAbort { txn_id });
        }
        self.step_ticks(20);
    }

    /// Executes a cross-shard atomic write batch using two-phase prepare/commit across
    /// the shard leaders. On timeout during prepare, prepared shards are aborted.
    pub fn execute_transaction(
        &mut self,
        batch: &WriteBatch,
        max_ticks: u64,
    ) -> Result<TransactionOutcome, String> {
        if batch.is_empty() {
            return Ok(TransactionOutcome {
                txn_id: 0,
                shards: Vec::new(),
                commit_indices: Vec::new(),
            });
        }
        let partitions = self.partition_batch_current(batch);
        let shards: Vec<usize> = partitions.keys().copied().collect();
        let txn_id = self.next_txn_id;
        self.next_txn_id += 1;
        let deadline = self.tick + max_ticks;

        let mut prepared: Vec<usize> = Vec::new();
        let mut prepare_targets: BTreeMap<usize, u64> = BTreeMap::new();
        for (&shard, shard_batch) in &partitions {
            match self.propose_with_deadline(
                shard,
                KvCommand::TxnPrepare {
                    txn_id,
                    batch: shard_batch.clone(),
                },
                deadline,
            ) {
                Ok(index) => {
                    prepared.push(shard);
                    prepare_targets.insert(shard, index);
                }
                Err(err) => {
                    self.abort_transaction(txn_id, &prepared);
                    return Err(err);
                }
            }
        }
        if let Err(err) = self.wait_until_applied(&prepare_targets, deadline.saturating_sub(self.tick)) {
            self.abort_transaction(txn_id, &prepared);
            return Err(err);
        }

        let mut commit_targets: BTreeMap<usize, u64> = BTreeMap::new();
        let mut commit_indices = Vec::with_capacity(shards.len());
        for &shard in &shards {
            let index = self.propose_with_deadline(shard, KvCommand::TxnCommit { txn_id }, deadline)?;
            commit_targets.insert(shard, index);
            commit_indices.push(index);
        }
        self.wait_until_applied(&commit_targets, deadline.saturating_sub(self.tick))?;

        Ok(TransactionOutcome {
            txn_id,
            shards,
            commit_indices,
        })
    }

    /// Deterministic background workload helper used by DST tests.
    pub fn propose_routed_workload(&mut self, count: usize) -> usize {
        let mut proposed = 0;
        for _ in 0..count {
            let seq = self.next_cmd_seq;
            self.next_cmd_seq += 1;
            let key = format!("key:{seq:05}").into_bytes();
            let value = format!("val:{seq:05}").into_bytes();
            if self.put_routed(key, value).is_some() {
                proposed += 1;
            }
        }
        proposed
    }
}

/// Convenience helper to build a small deterministic random key/value workload.
pub fn generate_key_value_batch(rng: &mut DeterministicRng, ops: usize) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for i in 0..ops {
        let key = format!("rand:{:04}:{i}", rng.gen_range(1000)).into_bytes();
        if rng.gen_bool(3, 4) {
            let val = vec![(rng.gen_range(251)) as u8; 8];
            batch.put(key, val);
        } else {
            batch.delete(key);
        }
    }
    batch
}
