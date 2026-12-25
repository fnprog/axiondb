use std::collections::BTreeMap;

use axion_graph::{
    export_wal_frames, Graph, GraphError, GraphWalBatch, SNAPSHOT_MAGIC, SNAPSHOT_VERSION,
    SNAPSHOT_VERSION_V1,
};
use axion_hal::{crc32c, Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::Value;

fn node(id: i64, label: &str) -> BTreeMap<String, Value> {
    let mut p = BTreeMap::new();
    p.insert("n".to_string(), Value::Int(id));
    let _ = label;
    p
}

fn read_bytes<E: Environment>(env: &mut E, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut bytes = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut bytes).unwrap();
    }
    bytes
}

fn write_bytes<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn wal_replay_crash_between_append_and_checkpoint_and_compaction() {
    let mut env = SimEnv::new(11, FaultConfig::lossless());
    let mut graph = Graph::new();
    graph
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap();
    assert_eq!(env.open_file("graph.wal").unwrap().len().unwrap(), 32);

    graph.add_node(1i64, "Person", node(1, "Person")).unwrap();
    graph.add_node(2i64, "Person", node(2, "Person")).unwrap();
    graph
        .add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new())
        .unwrap();
    let batch = graph
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .expect("committed batch");
    assert_eq!(batch.frames.len(), 5); // Begin + 3 ops + Commit
    assert!(env.open_file("graph.wal").unwrap().len().unwrap() > 32);
    // Simulated power loss after WAL fsync but before any new snapshot.
    env.crash();
    let replayed = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(replayed.node_count(), 2);
    assert_eq!(replayed.edge_count(), 1);
    assert_eq!(replayed, graph);
    assert_eq!(replayed.persisted_seq(), batch.end_seq);

    // Checkpoint compacts the WAL down to its header and advances the snapshot.
    let mut replayed = replayed;
    replayed
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap();
    assert_eq!(env.open_file("graph.wal").unwrap().len().unwrap(), 32);
    assert_eq!(replayed.persisted_seq(), batch.end_seq);
}

#[test]
fn torn_tail_and_uncommitted_tail_recoverably_truncate() {
    let mut env = SimEnv::new(12, FaultConfig::lossless());
    let mut graph = Graph::new();
    graph
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap();
    graph.add_node(1i64, "A", BTreeMap::new()).unwrap();
    let first = graph
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    let len_after_first = env.open_file("graph.wal").unwrap().len().unwrap();
    let after_first = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(after_first.node_count(), 1);
    graph.add_node(2i64, "B", BTreeMap::new()).unwrap();
    let second = graph
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();

    // Remove a few trailing bytes from the final Commit frame: torn tail.
    let full = read_bytes(&mut env, "graph.wal");
    let torn_len = full.len() - 5;
    {
        let mut f = env.open_file("graph.wal").unwrap();
        f.set_len(torn_len as u64).unwrap();
        f.sync_all().unwrap();
    }
    env.crash();
    let recovered = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(
        recovered, after_first,
        "torn second transaction must be dropped"
    );
    assert_eq!(recovered.persisted_seq(), first.end_seq);
    assert_eq!(
        env.open_file("graph.wal").unwrap().len().unwrap(),
        len_after_first
    );
    // Append remains contiguous after recovery truncation.
    let mut recovered = recovered;
    recovered.add_node(3i64, "C", BTreeMap::new()).unwrap();
    let next = recovered
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    assert_eq!(next.start_seq, first.end_seq + 1);
    assert_eq!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal")
            .unwrap()
            .node_count(),
        2
    );

    // Append another committed transaction, then drop only its trailing Commit
    // frame: the complete uncommitted Begin+Op frames are also recoverably truncated.
    let len_before_uncommitted = env.open_file("graph.wal").unwrap().len().unwrap();
    let mut recovered = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    recovered.add_node(4i64, "D", BTreeMap::new()).unwrap();
    recovered
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    let full2 = read_bytes(&mut env, "graph.wal");
    let commit_frame_len = 12 + (1 + 1 + 8 + 8); // prefix + fixed record header
    write_bytes(
        &mut env,
        "graph.wal",
        &full2[..full2.len() - commit_frame_len],
    );
    env.crash();
    let recovered2 = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(recovered2.node_count(), 2);
    assert_eq!(
        env.open_file("graph.wal").unwrap().len().unwrap(),
        len_before_uncommitted
    );
    let _ = second;
}

#[test]
fn corrupt_wal_header_frame_and_snapshot_mismatch_fail_closed() {
    let mut env = SimEnv::new(21, FaultConfig::lossless());
    let mut graph = Graph::new();
    graph
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap();
    graph.add_node(1i64, "A", BTreeMap::new()).unwrap();
    graph
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    let snap = read_bytes(&mut env, "graph.snap");
    let wal = read_bytes(&mut env, "graph.wal");

    // Header CRC tamper fails closed.
    let mut bad_header = wal.clone();
    bad_header[10] ^= 0x40;
    write_bytes(&mut env, "graph.wal", &bad_header);
    assert!(matches!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal"),
        Err(GraphError::CorruptWal(_))
    ));

    // Frame checksum tamper fails closed.
    let mut bad_frame = wal.clone();
    bad_frame[32 + 14] ^= 0x01;
    write_bytes(&mut env, "graph.wal", &bad_frame);
    assert!(matches!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal"),
        Err(GraphError::CorruptWal(_))
    ));

    // Restore WAL, then replace the snapshot with a different graph at the same
    // sequence (0): WAL checkpoint CRC mismatch fails closed.
    write_bytes(&mut env, "graph.wal", &wal);
    let mut other = Graph::new();
    other.add_node(99i64, "Other", BTreeMap::new()).unwrap();
    let other_snap = other.encode_snapshot();
    assert_ne!(crc32c(&snap), crc32c(&other_snap));
    write_bytes(&mut env, "graph.snap", &other_snap);
    assert!(matches!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal"),
        Err(GraphError::CorruptWal(_))
    ));

    // Snapshot tamper still rejected as CorruptSnapshot.
    let mut bad_snap = snap.clone();
    bad_snap[24] ^= 1;
    write_bytes(&mut env, "graph.snap", &bad_snap);
    assert!(matches!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal"),
        Err(GraphError::CorruptSnapshot(_))
    ));

    // Missing snapshot with non-empty WAL base fails closed.
    let _ = env.remove_file("graph.snap");
    write_bytes(&mut env, "graph.wal", &wal);
    assert!(matches!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal"),
        Err(GraphError::CorruptWal(_))
    ));
}

#[test]
fn legacy_v1_snapshot_decodes_and_upgrades_at_checkpoint() {
    let mut env = SimEnv::new(31, FaultConfig::lossless());
    // Hand-build a canonical v1 empty snapshot (payload = node count + edge count).
    let payload = [0u8; 16];
    let mut v1 = Vec::new();
    v1.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    v1.push(SNAPSHOT_VERSION_V1);
    v1.extend_from_slice(&[0, 0, 0]);
    v1.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    v1.extend_from_slice(&crc32c(&payload).to_le_bytes());
    v1.extend_from_slice(&payload);
    write_bytes(&mut env, "graph.snap", &v1);
    let graph = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(graph.node_count(), 0);
    assert_eq!(graph.persisted_seq(), 0);
    let decoded = Graph::decode_snapshot(&v1).unwrap();
    assert_eq!(decoded, Graph::new());
    assert_eq!(SNAPSHOT_VERSION, 2);

    let mut graph = graph;
    graph.add_node(7i64, "Legacy", BTreeMap::new()).unwrap();
    let batch = graph
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    assert_eq!(batch.start_seq, 1);
    let upgraded = read_bytes(&mut env, "graph.snap");
    assert_eq!(upgraded[4], SNAPSHOT_VERSION);
    let reloaded = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(reloaded.node_count(), 1);
    assert_eq!(reloaded.persisted_seq(), batch.end_seq);
}

#[test]
fn export_apply_batch_is_bounded_idempotent_and_gap_closed() {
    let mut env = SimEnv::new(41, FaultConfig::lossless());
    let mut primary = Graph::new();
    primary
        .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
        .unwrap();
    primary.begin_transaction().unwrap();
    primary.add_node(1i64, "A", BTreeMap::new()).unwrap();
    primary.add_node(2i64, "A", BTreeMap::new()).unwrap();
    primary.commit_transaction().unwrap();
    let batch = primary
        .append_wal(&mut env, "graph.snap", "graph.wal")
        .unwrap()
        .unwrap();
    assert_eq!(batch.start_seq, 1);

    // Bounded export returns committed frames after a sequence.
    let exported = export_wal_frames(&mut env, "graph.wal", 0, 32, 4096).unwrap();
    assert_eq!(exported, batch);
    let bounded = export_wal_frames(&mut env, "graph.wal", 0, 24, 4096).unwrap();
    assert_eq!(bounded.end_seq, batch.end_seq);
    assert!(matches!(
        export_wal_frames(&mut env, "graph.wal", 0, 2, 4096),
        Err(GraphError::WalGap(_))
    ));
    assert!(matches!(
        export_wal_frames(&mut env, "graph.wal", 0, 32, 16),
        Err(GraphError::WalGap(_))
    ));

    let encoded = batch.encode().unwrap();
    let decoded = GraphWalBatch::decode(&encoded).unwrap();
    assert_eq!(decoded, batch);

    // Apply to a fresh graph: applies once, idempotent duplicate is a no-op.
    let mut standby = Graph::new();
    assert!(standby.apply_wal_batch(&decoded).unwrap());
    assert_eq!(standby.node_count(), 2);
    assert!(!standby.apply_wal_batch(&decoded).unwrap());
    assert_eq!(standby.node_count(), 2);

    // Sequence gap fails closed and leaves state untouched.
    let mut gap = batch.clone();
    for frame in &mut gap.frames {
        frame.seq += 10;
    }
    gap.start_seq += 10;
    gap.end_seq += 10;
    let mut gap_target = Graph::new();
    assert!(matches!(
        gap_target.apply_wal_batch(&gap),
        Err(GraphError::WalGap(_))
    ));
    assert_eq!(gap_target.node_count(), 0);

    // Batch tamper fails closed.
    let mut bad = encoded.clone();
    bad[45] ^= 0xff;
    assert!(matches!(
        GraphWalBatch::decode(&bad),
        Err(GraphError::CorruptWal(_))
    ));
}

#[test]
fn replicated_snapshot_install_resets_wal_base_and_is_deterministic() {
    let mut env = SimEnv::new(51, FaultConfig::lossless());
    let mut primary = Graph::new();
    primary.add_node(9i64, "Z", BTreeMap::new()).unwrap();
    primary.begin_transaction().unwrap();
    primary.add_node(10i64, "Y", BTreeMap::new()).unwrap();
    primary.commit_transaction().unwrap();
    let snapshot = primary.export_replication_snapshot().unwrap();

    let standby =
        Graph::install_persistent_snapshot(&mut env, "graph.snap", "graph.wal", &snapshot).unwrap();
    assert_eq!(standby.node_count(), 2);
    assert_eq!(env.open_file("graph.wal").unwrap().len().unwrap(), 32);
    assert_eq!(standby.persisted_seq(), primary.persisted_seq());
    assert_eq!(
        Graph::load_persistent(&mut env, "graph.snap", "graph.wal")
            .unwrap()
            .export_replication_snapshot()
            .unwrap(),
        snapshot
    );
    // Same canonical snapshot bytes across duplicate installs.
    let installed =
        Graph::install_persistent_snapshot(&mut env, "graph.snap", "graph.wal", &snapshot).unwrap();
    assert_eq!(installed.export_replication_snapshot().unwrap(), snapshot);

    // Legacy v1 snapshots are rejected as replication snapshots (missing metadata).
    let mut v1 = Vec::new();
    let payload = [0u8; 16];
    v1.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    v1.push(SNAPSHOT_VERSION_V1);
    v1.extend_from_slice(&[0, 0, 0]);
    v1.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    v1.extend_from_slice(&crc32c(&payload).to_le_bytes());
    v1.extend_from_slice(&payload);
    assert!(matches!(
        Graph::install_persistent_snapshot(&mut env, "graph.snap", "graph.wal", &v1),
        Err(GraphError::CorruptSnapshot(_))
    ));
}
