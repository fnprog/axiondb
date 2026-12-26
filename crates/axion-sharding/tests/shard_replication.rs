use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_schema::{QueryResult, Value};
use axion_sharding::{
    shard_replica_status, ShardReplicaConfig, ShardReplicaServer, SqlShardCluster,
    TcpShardReplicator,
};

static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_shard_repl_{}_{}_{}",
            tag,
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start_replica(
    shard: usize,
    dir: PathBuf,
    token: Option<&str>,
) -> ShardReplicaServer {
    ShardReplicaServer::start_with_shutdown(
        ShardReplicaConfig {
            shard_index: shard,
            listen_addr: "127.0.0.1:0".to_string(),
            data_dir: dir,
            token: token.map(str::to_string),
            #[cfg(feature = "tls")]
            tls_server: None,
        },
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

fn primary_shard_state(cluster: &SqlShardCluster<OsEnv>, shard: usize) -> (u64, u64) {
    let engine = cluster.shard_engine(shard).unwrap();
    (
        engine.store().latest_lsn(),
        engine.store().committed_state_checksum().unwrap(),
    )
}

fn count(cluster: &mut SqlShardCluster<OsEnv>, sql: &str) -> i64 {
    let results = cluster.execute_sql(sql).unwrap();
    match &results[0] {
        QueryResult::Rows { rows, .. } => match &rows[0][0] {
            Value::Int(v) => *v,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn bounded_synchronous_shard_replication_quorum_snapshot_and_promotion() {
    let root = TempDir::new("e2e");
    let primary_shards: Vec<PathBuf> = (0..2)
        .map(|idx| {
            let d = root.0.join(format!("primary-shard-{idx}"));
            fs::create_dir_all(&d).unwrap();
            d
        })
        .collect();
    let replica_dirs: Vec<PathBuf> = (0..2)
        .map(|idx| {
            let d = root.0.join(format!("replica-shard-{idx}"));
            fs::create_dir_all(&d).unwrap();
            d
        })
        .collect();
    let coord = root.0.join("coord");
    fs::create_dir_all(&coord).unwrap();

    let mut replica0 = start_replica(0, replica_dirs[0].clone(), None);
    let mut replica1 = start_replica(1, replica_dirs[1].clone(), None);
    let addrs = vec![
        vec![replica0.local_addr().to_string()],
        vec![replica1.local_addr().to_string()],
    ];
    let replicator = Arc::new(
        TcpShardReplicator::new(addrs.clone(), None, Duration::from_secs(2)).unwrap(),
    );
    let mut cluster = SqlShardCluster::open_disk_dirs(&primary_shards, &[coord.clone()]).unwrap();
    cluster.attach_shard_replication(replicator.clone());

    cluster
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    for id in 1..=20_i64 {
        cluster
            .execute_sql(&format!("INSERT INTO items VALUES ({id}, {})", id * 10))
            .unwrap();
    }
    let rows_before = count(&mut cluster, "SELECT COUNT(*) FROM items");
    assert_eq!(rows_before, 20);
    for shard in 0..2 {
        let (lsn, checksum) = primary_shard_state(&cluster, shard);
        let replica = if shard == 0 { &replica0 } else { &replica1 };
        let st = replica.status().unwrap();
        assert_eq!(st.latest_lsn, lsn, "shard {shard} lsn");
        assert_eq!(st.state_checksum, checksum, "shard {shard} checksum");
    }
    // External status query uses the same framed TCP protocol + token rules.
    assert_eq!(
        shard_replica_status(&addrs[0][0], None, Duration::from_secs(1)).unwrap().0,
        primary_shard_state(&cluster, 0).0
    );

    // Cross-shard transaction replicates frames to both replicas.
    let mut per_shard = std::collections::BTreeSet::new();
    let mut ids = Vec::new();
    for id in 100..200_i64 {
        if per_shard.insert(cluster.shard_for_pk(&Value::Int(id))) {
            ids.push(id);
        }
        if per_shard.len() == 2 {
            break;
        }
    }
    let stmts: Vec<String> = ids
        .iter()
        .map(|id| format!("INSERT INTO items VALUES ({id}, 7)"))
        .collect();
    let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
    let outcome = cluster.execute_transaction(&refs).unwrap();
    assert_eq!(outcome.shards.len(), 2);
    assert_eq!(count(&mut cluster, "SELECT COUNT(*) FROM items"), 22);
    for shard in 0..2 {
        let (lsn, checksum) = primary_shard_state(&cluster, shard);
        let st = (if shard == 0 { &replica0 } else { &replica1 })
            .status()
            .unwrap();
        assert_eq!((st.latest_lsn, st.state_checksum), (lsn, checksum));
    }

    // Quorum loss (only replica for shard 1 is down) fails closed.
    replica1.stop();
    let target = (300..400)
        .find(|id| cluster.shard_for_pk(&Value::Int(*id)) == 1)
        .unwrap();
    let err = cluster
        .execute_sql(&format!("INSERT INTO items VALUES ({target}, 1)"))
        .unwrap_err();
    assert!(err.to_string().contains("shard replication failed"), "{err}");

    // Restart replica1; the next mutation catches it up via snapshot install.
    let mut replica1 = start_replica(1, replica_dirs[1].clone(), None);
    // Put the new server at a new port and rebuild the replicator matching it.
    let addrs = vec![
        vec![replica0.local_addr().to_string()],
        vec![replica1.local_addr().to_string()],
    ];
    let replicator = Arc::new(
        TcpShardReplicator::new(addrs.clone(), None, Duration::from_secs(2)).unwrap(),
    );
    // attach replaces the old endpoint list.
    cluster.attach_shard_replication(replicator);
    // The failed write was applied locally before replication failed closed;
    // a later mutation on that shard bootstraps the restarted replica from the
    // authoritative snapshot, including the previously failed row.
    assert_eq!(
        count(&mut cluster, &format!("SELECT COUNT(*) FROM items WHERE id = {target}")),
        1
    );
    let target2 = (500..600)
        .find(|id| cluster.shard_for_pk(&Value::Int(*id)) == 1)
        .unwrap();
    cluster
        .execute_sql(&format!("INSERT INTO items VALUES ({target2}, 9)"))
        .unwrap();
    let (lsn, checksum) = primary_shard_state(&cluster, 1);
    let st = replica1.status().unwrap();
    assert_eq!(st.latest_lsn, lsn);
    assert_eq!(st.state_checksum, checksum);

    // Promote replicas after primary failure: stop replicas, open their dirs as
    // fresh primary shard dirs, and verify replicated rows are readable.
    let expected_total = count(&mut cluster, "SELECT COUNT(*) FROM items");
    replica0.stop();
    replica1.stop();
    drop(cluster);
    let mut promoted =
        SqlShardCluster::open_disk_dirs(&replica_dirs, &[coord.clone()]).unwrap();
    assert_eq!(count(&mut promoted, "SELECT COUNT(*) FROM items"), expected_total);
    let results = promoted
        .execute_sql("SELECT v FROM items WHERE id = 7")
        .unwrap();
    assert_eq!(results.len(), 1);
}

#[test]
fn shard_replica_auth_rejects_wrong_token() {
    let root = TempDir::new("auth");
    let dir = root.0.join("replica");
    fs::create_dir_all(&dir).unwrap();
    let mut replica = ShardReplicaServer::start(ShardReplicaConfig {
        shard_index: 0,
        listen_addr: "127.0.0.1:0".to_string(),
        data_dir: dir,
        token: Some("repl-secret".to_string()),
        #[cfg(feature = "tls")]
        tls_server: None,
    })
    .unwrap();
    let addr = replica.local_addr().to_string();
    assert!(shard_replica_status(&addr, Some("wrong"), Duration::from_secs(1)).is_err());
    assert!(shard_replica_status(&addr, Some("repl-secret"), Duration::from_secs(1)).is_ok());
    // Missing token client configuration is rejected for non-loopback only; loopback
    // missing token is rejected by server auth above.
    assert!(shard_replica_status(&addr, None, Duration::from_secs(1)).is_err());
    replica.stop();
}

#[test]
fn shard_replicator_config_validation() {
    assert!(TcpShardReplicator::new(
        vec![vec!["0.0.0.0:9000".to_string()]],
        None,
        Duration::from_secs(1),
    )
    .unwrap_err()
    .contains("non-loopback"));
    assert!(TcpShardReplicator::new(
        vec![vec!["0.0.0.0:9000".to_string()]],
        Some("token".to_string()),
        Duration::from_secs(1),
    )
    .is_ok());
    assert!(ShardReplicaConfig {
        shard_index: 0,
        listen_addr: "0.0.0.0:9000".to_string(),
        data_dir: PathBuf::from("/tmp/x"),
        token: None,
        #[cfg(feature = "tls")]
        tls_server: None,
    }
    .validate()
    .is_err());
}
