use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use axion_sharding::{
    ControlCommand, ControlPlaneClient, ControlPlaneConfig, ControlPlaneNode, IntentStatus,
    JournalIntent, MemberInfo, ReshardOp, RoutingTable, SqlShardCluster,
};

struct TempDirs(Vec<PathBuf>);

static TEMP_SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

impl TempDirs {
    fn new(tag: &str, count: usize) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let base = std::env::temp_dir().join(format!(
            "axion_control_plane_{}_{}_{}",
            tag,
            std::process::id(),
            seq
        ));
        let mut dirs = Vec::new();
        for idx in 0..count {
            let dir = base.join(format!("n{idx}"));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            dirs.push(dir);
        }
        Self(dirs)
    }
}

impl Drop for TempDirs {
    fn drop(&mut self) {
        for dir in &self.0 {
            let _ = fs::remove_dir_all(dir);
        }
        if let Some(base) = self.0.first().and_then(|p| p.parent()) {
            let _ = fs::remove_dir_all(base);
        }
    }
}

struct TestCluster {
    nodes: Vec<Option<ControlPlaneNode>>,
    addrs: BTreeMap<u64, String>,
    data_dirs: BTreeMap<u64, PathBuf>,
    token: Option<String>,
    _dirs: TempDirs,
}

impl TestCluster {
    fn start(count: usize, token: Option<&str>) -> Self {
        let dirs = TempDirs::new("cluster", count);
        let mut listeners = Vec::new();
        let mut addrs = BTreeMap::new();
        for idx in 0..count {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            addrs.insert(idx as u64 + 1, listener.local_addr().unwrap().to_string());
            listeners.push(listener);
        }
        let mut nodes = Vec::new();
        let mut data_dirs = BTreeMap::new();
        for idx in 0..count {
            let id = idx as u64 + 1;
            data_dirs.insert(id, dirs.0[idx].clone());
            let mut cfg = ControlPlaneConfig::new(id, addrs[&id].clone(), dirs.0[idx].clone());
            for (peer_id, addr) in &addrs {
                cfg = cfg.with_peer(*peer_id, addr.clone());
            }
            cfg = cfg
                .with_token(token.map(str::to_string))
                .clone();
            cfg.snapshot_after_entries = 8;
            let shutdown = Arc::new(AtomicBool::new(false));
            let node = ControlPlaneNode::start_on(cfg, listeners.remove(0), shutdown).unwrap();
            nodes.push(Some(node));
        }
        Self {
            nodes,
            addrs,
            data_dirs,
            token: token.map(str::to_string),
            _dirs: dirs,
        }
    }

    fn client(&self) -> ControlPlaneClient {
        let addrs: Vec<String> = self.addrs.values().cloned().collect();
        ControlPlaneClient::new(
            addrs,
            self.token.clone(),
            Duration::from_millis(800),
        )
        .unwrap()
    }

    fn restart(&mut self, id: u64) {
        let idx = (id - 1) as usize;
        self.nodes[idx] = None;
        let addr = self.addrs[&id].clone();
        let data_dir = self.data_dirs[&id].clone();
        let mut cfg = ControlPlaneConfig::new(id, addr, data_dir);
        for (peer_id, peer_addr) in &self.addrs {
            cfg = cfg.with_peer(*peer_id, peer_addr.clone());
        }
        cfg = cfg.with_token(self.token.clone());
        cfg.snapshot_after_entries = 8;
        let listener = loop {
            match TcpListener::bind(&cfg.listen_addr) {
                Ok(listener) => break listener,
                Err(_) => thread::sleep(Duration::from_millis(20)),
            }
        };
        let node = ControlPlaneNode::start_on(
            cfg,
            listener,
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        self.nodes[idx] = Some(node);
    }
}

fn wait_leader(client: &ControlPlaneClient, timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(status) = client.status() {
            if status.role == "leader" && client.metadata().is_ok() {
                return status.node_id;
            }
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for control plane leader");
        }
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn three_node_tcp_control_plane_leader_metadata_2pc_and_failover() {
    let mut cluster = TestCluster::start(3, Some("cluster-secret"));
    let client = cluster.client();

    // Unauthorized token fails closed.
    let bad = ControlPlaneClient::new(
        cluster.addrs.values().cloned().collect(),
        Some("wrong-token".to_string()),
        Duration::from_millis(500),
    )
    .unwrap();
    assert!(bad.status().is_err());

    let leader_id = wait_leader(&client, Duration::from_secs(6));
    assert!((1..=3).contains(&leader_id));

    // Metadata membership + routing table replicated to quorum.
    client
        .upsert_member(MemberInfo {
            id: 10,
            addr: "127.0.0.1:9999".to_string(),
            voter: false,
        })
        .unwrap();
    let mut routing = RoutingTable::uniform(3);
    routing = routing
        .apply(&axion_sharding::ReshardOp::Split {
            at_token: 1_500_000_000,
            new_owner: 2,
        })
        .unwrap();
    client.set_routing_table(routing.clone()).unwrap();

    // Coordinator 2PC high-water + preparing intent + commit decision.
    let txn_id = client.allocate_txn_id().unwrap();
    assert_eq!(txn_id, 1);
    let payload = b"intent-payload".to_vec();
    client
        .put_intent(txn_id, IntentStatus::Preparing, &payload)
        .unwrap();
    client
        .put_intent(txn_id, IntentStatus::Commit, &payload)
        .unwrap();
    let meta = client.metadata().unwrap();
    assert_eq!(meta.members.get(&10).unwrap().addr, "127.0.0.1:9999");
    assert_eq!(meta.routing.as_ref().unwrap(), &routing);
    assert_eq!(meta.high_water, 1);
    assert_eq!(meta.intents.get(&txn_id).unwrap().status, IntentStatus::Commit);
    assert_eq!(meta.intents.get(&txn_id).unwrap().payload, payload);

    // A client seeded with a follower-only address follows the NotLeader hint
    // to the leader and reads the linearizable metadata.
    let follower_id = (1..=3).find(|id| *id != leader_id).unwrap();
    let follower_addr = cluster.addrs[&follower_id].clone();
    let follower_client = ControlPlaneClient::new(
        vec![follower_addr],
        cluster.token.clone(),
        Duration::from_millis(500),
    )
    .unwrap();
    assert_eq!(follower_client.metadata().unwrap(), meta);
    let follower_node = cluster.nodes[(follower_id - 1) as usize].as_ref().unwrap();
    assert_ne!(follower_node.status().unwrap().role, "leader");

    // Crash leader: remaining majority elects a new leader and serves committed state.
    let leader_idx = (leader_id - 1) as usize;
    cluster.nodes[leader_idx] = None;
    let deadline = Instant::now() + Duration::from_secs(8);
    let new_leader = loop {
        if let Ok(status) = client.status() {
            if status.role == "leader" && status.node_id != leader_id {
                break status.node_id;
            }
        }
        if Instant::now() >= deadline {
            let states: Vec<_> = cluster
                .nodes
                .iter()
                .enumerate()
                .filter_map(|(i, n)| n.as_ref().map(|n| (i, n.status())))
                .collect();
            panic!("no failover leader elected; client status={:?} nodes={:?}", client.status(), states);
        }
        thread::sleep(Duration::from_millis(25));
    };
    assert_ne!(new_leader, leader_id);
    let meta_after = client.metadata().unwrap();
    assert_eq!(meta_after.routing.as_ref().unwrap(), &routing);
    assert_eq!(
        meta_after.intents.get(&txn_id).unwrap().status,
        IntentStatus::Commit
    );
    assert_eq!(meta_after.high_water, 1);

    // New leader commits more metadata.
    let txn2 = client.allocate_txn_id().unwrap();
    assert_eq!(txn2, 2);
    client
        .put_intent(txn2, IntentStatus::Preparing, b"second")
        .unwrap();
    client
        .put_intent(txn2, IntentStatus::Commit, b"second")
        .unwrap();
    client.delete_intent(txn_id).unwrap();

    // Restart crashed node: catches up via Raft AppendEntries/snapshot and agrees.
    cluster.restart(leader_id);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let meta = client.metadata().unwrap();
        if meta.high_water == 2 && !meta.intents.contains_key(&txn_id) {
            break;
        }
        assert!(Instant::now() < deadline, "restarted node/metadata did not converge");
        thread::sleep(Duration::from_millis(30));
    }
    // Wait until restarted node's local applied index reflects leader commits.
    let restarted = cluster.nodes[leader_idx].as_ref().unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let st = restarted.status().unwrap();
        if st.applied_index >= 4 && st.term >= 1 {
            assert!(st.snapshot_index > 0 || st.last_log_index >= st.applied_index);
            break;
        }
        assert!(Instant::now() < deadline, "restarted node did not catch up: {st:?}");
        thread::sleep(Duration::from_millis(30));
    }

    // Quorum loss: stop two of three nodes; the lone minority cannot ack
    // metadata reads or writes (fail closed).
    cluster.nodes[0] = None;
    cluster.nodes[1] = None;
    let short = ControlPlaneClient::new(
        cluster.addrs.values().cloned().collect(),
        cluster.token.clone(),
        Duration::from_millis(350),
    )
    .unwrap();
    assert!(short.metadata().is_err(), "minority read must fail closed");
    let failed = short
        .propose(ControlCommand::PutIntent(JournalIntent {
            txn_id: 99,
            status: IntentStatus::Preparing,
            payload: vec![9],
        }))
        .is_err();
    assert!(failed, "minority write must fail closed");
    assert!(short.allocate_txn_id().is_err());

    // Restore quorum (nodes 1 and 2); committed state is still intact and new
    // writes are ordered after recovery.
    cluster.restart(1);
    cluster.restart(2);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(meta) = client.metadata() {
            assert_eq!(meta.high_water, 2);
            assert!(!meta.intents.contains_key(&99));
            break;
        }
        assert!(Instant::now() < deadline, "cluster did not heal after quorum restored");
        thread::sleep(Duration::from_millis(30));
    }
    let next = client.allocate_txn_id().unwrap();
    assert_eq!(next, 3);
}

#[test]
fn single_node_restart_recovers_metadata_snapshot_and_log() {
    let cluster = TestCluster::start(1, None);
    let client = cluster.client();
    let leader = wait_leader(&client, Duration::from_secs(4));
    assert_eq!(leader, 1);
    let mut routing = RoutingTable::uniform(2);
    routing = routing
        .apply(&axion_sharding::ReshardOp::Split {
            at_token: 2_000_000_000,
            new_owner: 1,
        })
        .unwrap();
    client.set_routing_table(routing.clone()).unwrap();
    for _ in 0..12 {
        client.allocate_txn_id().unwrap();
    }
    client
        .put_intent(7, IntentStatus::Preparing, b"seven")
        .unwrap();
    client
        .put_intent(7, IntentStatus::Commit, b"seven")
        .unwrap();
    let before = client.metadata().unwrap();
    assert_eq!(before.high_water, 12);
    assert!(before.revision >= 14);

    // Drop the node and restart from the same data dir; snapshot/log recover metadata.
    let mut cluster = cluster;
    cluster.restart(1);
    let client = cluster.client();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(after) = client.metadata() {
            assert_eq!(after.routing.as_ref(), Some(&routing));
            assert_eq!(after.high_water, 12);
            assert_eq!(after.intents.get(&7).unwrap().status, IntentStatus::Commit);
            break;
        }
        assert!(Instant::now() < deadline, "restarted node did not recover metadata");
        thread::sleep(Duration::from_millis(30));
    }
}


#[test]
fn sharded_sql_cluster_uses_network_coordinator_across_failover_and_restart() {
    let mut control = TestCluster::start(3, Some("sql-secret"));
    let client = control.client();
    wait_leader(&client, Duration::from_secs(6));

    let dirs = TempDirs::new("sqlcluster", 1);
    let shard_dirs: Vec<PathBuf> = (0..3)
        .map(|idx| {
            let dir = dirs.0[0].join(format!("shard-{idx}"));
            fs::create_dir_all(&dir).unwrap();
            dir
        })
        .collect();
    let coord_dir = dirs.0[0].join("coord");
    fs::create_dir_all(&coord_dir).unwrap();

    let network: std::sync::Arc<dyn axion_sharding::RemoteCoordinator> =
        std::sync::Arc::new(client.clone());
    let mut cluster =
        SqlShardCluster::open_disk_dirs_with_network(&shard_dirs, &[coord_dir.clone()], network)
            .unwrap();
    cluster
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    for id in 1..=30_i64 {
        cluster
            .execute_sql(&format!("INSERT INTO items VALUES ({id}, {})", id * 3))
            .unwrap();
    }

    // Cross-shard transaction commits through networked coordinator journal/high-water.
    let mut shards = std::collections::BTreeSet::new();
    let mut span = Vec::new();
    for id in 400..500_i64 {
        let shard = cluster.shard_for_pk(&axion_schema::Value::Int(id));
        if shards.insert(shard) {
            span.push(id);
        }
        if shards.len() == 3 {
            break;
        }
    }
    assert_eq!(shards.len(), 3);
    let stmts: Vec<String> = span
        .iter()
        .enumerate()
        .map(|(i, id)| format!("INSERT INTO items VALUES ({id}, {})", 1000 + i as i64))
        .collect();
    let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
    let outcome = cluster.execute_transaction(&refs).unwrap();
    assert_eq!(outcome.shards.len(), 3);
    let meta = client.metadata().unwrap();
    assert!(meta.high_water >= 1);
    assert!(meta.intents.is_empty(), "committed intent should be removed: {:?}", meta.intents);

    // Reshard cutover routes through network control plane and survives leader failover.
    let range0 = cluster.routing_table().ranges()[0].clone();
    let at_token = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
    let version = cluster
        .run_reshard(ReshardOp::Split {
            at_token,
            new_owner: 2,
        })
        .unwrap();
    assert_eq!(version, 2);
    let meta = client.metadata().unwrap();
    assert_eq!(meta.routing.as_ref().unwrap().version(), 2);
    let routed_table = meta.routing.clone().unwrap();

    // Durable prepared intent in the network journal survives coordinator failover;
    // reopening the cluster recovers/aborts it idempotently.
    let prep_stmts = [format!("INSERT INTO items VALUES ({}, 77)", 900), format!("INSERT INTO items VALUES ({}, 78)", 901)];
    let prep_refs: Vec<&str> = prep_stmts.iter().map(String::as_str).collect();
    let txn_id = cluster.prepare_transaction(&prep_refs).unwrap();
    let meta = client.metadata().unwrap();
    assert_eq!(meta.intents.get(&txn_id).unwrap().status, IntentStatus::Preparing);

    // Kill current control leader and wait for majority failover.
    let old_leader = {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(st) = client.status() {
                if st.role == "leader" {
                    break st.node_id;
                }
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(20));
        }
    };
    control.nodes[(old_leader - 1) as usize] = None;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(st) = client.status() {
            if st.role == "leader" && st.node_id != old_leader {
                break;
            }
        }
        assert!(Instant::now() < deadline, "no failover leader for SQL coordinator");
        thread::sleep(Duration::from_millis(25));
    }
    let meta = client.metadata().unwrap();
    assert_eq!(meta.routing.as_ref().unwrap(), &routed_table);
    assert_eq!(meta.intents.get(&txn_id).unwrap().status, IntentStatus::Preparing);

    // Crash/open coordinator: reopen cluster adopts network routing/high-water and
    // recover aborts the prepared intent without applying its rows.
    drop(cluster);
    let network: std::sync::Arc<dyn axion_sharding::RemoteCoordinator> =
        std::sync::Arc::new(client.clone());
    let mut reopened =
        SqlShardCluster::open_disk_dirs_with_network(&shard_dirs, &[coord_dir.clone()], network)
            .unwrap();
    assert_eq!(reopened.routing_table().version(), 2);
    let report = reopened.recover().unwrap();
    assert!(report.aborted.contains(&txn_id), "{report:?}");
    let check = reopened
        .execute_sql("SELECT COUNT(*) FROM items WHERE id = 900")
        .unwrap();
    match &check[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, &vec![vec![axion_schema::Value::Int(0)]])
        }
        other => panic!("unexpected result {other:?}"),
    }
    let meta = client.metadata().unwrap();
    assert!(meta.intents.is_empty());

    // Restart crashed control node and verify it catches up with the routing table.
    control.restart(old_leader);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let node = control.nodes[(old_leader - 1) as usize].as_ref().unwrap();
        if let Some(st) = node.status() {
            if st.routing_version == Some(2) && st.high_water >= 1 {
                break;
            }
            if Instant::now() >= deadline {
                panic!("restarted control node did not catch up: {st:?}");
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn lagging_follower_applies_installed_snapshot_metadata() {
    let mut cluster = TestCluster::start(3, Some("cluster-secret"));
    let client = cluster.client();
    let leader = wait_leader(&client, Duration::from_secs(6));
    let follower_id = (1..=3).find(|id| *id != leader).unwrap();
    let follower_idx = (follower_id - 1) as usize;
    cluster.nodes[follower_idx] = None;
    for _ in 0..12 {
        client.allocate_txn_id().unwrap();
    }
    let expected = client.metadata().unwrap();
    assert!(expected.high_water >= 12);
    let leader_status = cluster.nodes[(leader - 1) as usize]
        .as_ref()
        .unwrap()
        .status()
        .unwrap();
    assert!(
        leader_status.snapshot_index > 0,
        "leader must compact to trigger InstallSnapshot: {leader_status:?}"
    );

    cluster.restart(follower_id);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let st = cluster.nodes[follower_idx]
            .as_ref()
            .unwrap()
            .status();
        if let Some(st) = &st {
            if st.metadata_revision == expected.revision
                && st.high_water == expected.high_water
                && st.snapshot_index > 0
            {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "restarted follower did not apply installed snapshot: {st:?}, expected revision {} high_water {}",
            expected.revision,
            expected.high_water
        );
        thread::sleep(Duration::from_millis(20));
    }
}
