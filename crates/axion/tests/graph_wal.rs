#![cfg(feature = "graph")]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use axion::graph::{export_wal_frames, Graph, GraphWalRecord, GRAPH_WAL_FILE};
use axion::{Axion, AxionError, Value, GRAPH_SNAPSHOT_FILE};
use axion_hal::OsEnv;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "axion-graph-wal-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&path);
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn wal_len(dir: &Path) -> u64 {
    fs::metadata(dir.join(GRAPH_WAL_FILE)).unwrap().len()
}

#[test]
fn sql_wal_replay_rollback_checkpoint_and_typed_save_graph() {
    let dir = TempDir::new("facade");
    let mut db = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert!(dir.0.join(GRAPH_SNAPSHOT_FILE).exists());
    assert!(dir.0.join(GRAPH_WAL_FILE).exists());
    assert_eq!(wal_len(&dir.0), 32);

    db.execute_graph_sql_script(
        "CREATE NODE 1 :Person {name: 'A'}; CREATE NODE 2 :Person {name: 'B'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2",
    )
    .unwrap();
    assert!(wal_len(&dir.0) > 32, "SQL mutations must be in graph WAL");
    // Fresh handle replays the WAL over the old checkpoint snapshot.
    let fresh = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert_eq!(fresh.graph().unwrap().node_count(), 2);
    assert_eq!(fresh.graph().unwrap().edge_count(), 1);

    // Explicit transaction rollback writes a rollback marker but no mutation.
    let before_rollback_len = wal_len(&dir.0);
    db.execute_graph_sql("BEGIN GRAPH").unwrap();
    db.execute_graph_sql("CREATE NODE 99 :Person").unwrap();
    db.execute_graph_sql("ROLLBACK").unwrap();
    assert!(wal_len(&dir.0) > before_rollback_len);
    let reopened = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert!(!reopened
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(99)));
    // Inspect canonical WAL frames: transaction markers and rollback are present.
    let mut env = OsEnv::new(dir.0.clone()).unwrap();
    let frames = export_wal_frames(&mut env, GRAPH_WAL_FILE, 0, 256, 1 << 20).unwrap();
    let kinds: Vec<bool> = frames
        .frames
        .iter()
        .map(|f| matches!(f.record, GraphWalRecord::RollbackTxn))
        .collect();
    assert!(kinds.iter().any(|x| *x), "WAL must contain rollback marker");

    // Failed script leaves WAL length unchanged and state unmodified.
    let before_fail = wal_len(&dir.0);
    assert!(db
        .execute_graph_sql("BEGIN GRAPH; CREATE NODE 50 :P; CREATE NODE 50 :P")
        .is_err());
    assert_eq!(wal_len(&dir.0), before_fail);
    assert!(!db
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(50)));

    // Explicit commit across calls persists through WAL.
    db.execute_graph_sql("BEGIN GRAPH").unwrap();
    db.execute_graph_sql("CREATE NODE 3 :Person {name: 'C'}")
        .unwrap();
    db.execute_graph_sql("COMMIT").unwrap();
    let reopened = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert!(reopened
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(3)));

    // checkpoint() compacts committed WAL into graph.snap v2.
    db.checkpoint().unwrap();
    assert_eq!(wal_len(&dir.0), 32);
    assert_eq!(fs::read(dir.0.join(GRAPH_SNAPSHOT_FILE)).unwrap()[4], 2);
    let reopened = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert_eq!(reopened.graph().unwrap().node_count(), 3);

    // Direct typed mutations are staged until save_graph, then durable.
    db.graph_mut()
        .unwrap()
        .add_node(
            4i64,
            "Typed",
            BTreeMap::from([("v".to_string(), Value::Int(4))]),
        )
        .unwrap();
    let staged = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert!(!staged
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(4)));
    db.save_graph().unwrap();
    assert_eq!(wal_len(&dir.0), 32);
    let saved = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert!(saved
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(4)));
}

#[test]
fn corrupt_graph_wal_fails_closed_and_tamper_is_detected() {
    let dir = TempDir::new("corrupt");
    let mut db = Axion::open_with_profile(&dir.0, "graph").unwrap();
    db.execute_graph_sql("CREATE NODE 1 :A").unwrap();
    drop(db);
    let snap = fs::read(dir.0.join(GRAPH_SNAPSHOT_FILE)).unwrap();
    let wal = fs::read(dir.0.join(GRAPH_WAL_FILE)).unwrap();
    assert!(wal.len() > 32);

    // Header tamper -> CorruptWal on open.
    let mut bad = wal.clone();
    bad[5] ^= 0x20;
    fs::write(dir.0.join(GRAPH_WAL_FILE), &bad).unwrap();
    match Axion::open_with_profile(&dir.0, "graph") {
        Err(AxionError::Graph(axion::graph::GraphError::CorruptWal(_))) => {}
        Err(err) => panic!("expected graph WAL corruption, got {err}"),
        Ok(_) => panic!("expected graph WAL corruption, opened successfully"),
    }

    // Frame payload tamper -> CorruptWal.
    let mut bad_frame = wal.clone();
    let idx = 32 + 12 + 3;
    bad_frame[idx] ^= 0x01;
    fs::write(dir.0.join(GRAPH_WAL_FILE), &bad_frame).unwrap();
    assert!(matches!(
        Axion::open_with_profile(&dir.0, "graph"),
        Err(AxionError::Graph(axion::graph::GraphError::CorruptWal(_)))
    ));

    // Snapshot tamper -> CorruptSnapshot fail closed.
    fs::write(dir.0.join(GRAPH_WAL_FILE), &wal).unwrap();
    let mut bad_snap = snap;
    bad_snap[24] ^= 0x02;
    fs::write(dir.0.join(GRAPH_SNAPSHOT_FILE), &bad_snap).unwrap();
    assert!(matches!(
        Axion::open_with_profile(&dir.0, "graph"),
        Err(AxionError::Graph(
            axion::graph::GraphError::CorruptSnapshot(_)
        ))
    ));
}

#[test]
fn graph_wal_torn_tail_recoverable_via_facade_open() {
    let dir = TempDir::new("torn");
    let mut db = Axion::open_with_profile(&dir.0, "graph").unwrap();
    db.execute_graph_sql("CREATE NODE 1 :A").unwrap();
    let before = Graph::load_persistent(
        &mut OsEnv::new(dir.0.clone()).unwrap(),
        GRAPH_SNAPSHOT_FILE,
        GRAPH_WAL_FILE,
    )
    .unwrap();
    db.execute_graph_sql("CREATE NODE 2 :B").unwrap();
    drop(db);
    // Truncate final Commit frame partially; open recovers first mutation.
    let wal = fs::read(dir.0.join(GRAPH_WAL_FILE)).unwrap();
    fs::write(dir.0.join(GRAPH_WAL_FILE), &wal[..wal.len() - 7]).unwrap();
    let recovered = Axion::open_with_profile(&dir.0, "graph").unwrap();
    assert_eq!(recovered.graph().unwrap().node_count(), 1);
    assert!(recovered
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(1)));
    assert_eq!(
        recovered.graph().unwrap().encode_snapshot(),
        before.encode_snapshot()
    );
}
