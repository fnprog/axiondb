#![cfg(feature = "tls")]

use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_sharding::{
    shard_replica_status, shard_replica_status_with_tls, ControlPlaneClient, ControlPlaneConfig,
    ControlPlaneNode, ShardReplicaConfig, ShardReplicaServer, SqlShardCluster, TcpShardReplicator,
};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

const CERT: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem");
const KEY: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem");
const CA: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/ca_cert.pem");

static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_sharding_tls_{}_{}_{}",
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

#[allow(deprecated)]
fn server_config() -> Arc<ServerConfig> {
    let certs: Vec<_> = rustls_pemfile::certs(&mut &CERT[..])
        .collect::<Result<_, _>>()
        .expect("test cert");
    let key = rustls_pemfile::private_key(&mut &KEY[..])
        .expect("test key")
        .expect("private key");
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    )
}

#[allow(deprecated)]
fn client_config() -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut &CA[..]) {
        roots.add(cert.expect("CA cert")).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

#[test]
fn control_plane_raft_and_client_are_tls_only() {
    let root = TempDir::new("control");
    let mut listeners = Vec::new();
    let mut addrs = BTreeMap::new();
    for idx in 0..3u64 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addrs.insert(idx + 1, listener.local_addr().unwrap().to_string());
        listeners.push(listener);
    }
    let mut nodes = Vec::new();
    for idx in 0..3u64 {
        let id = idx + 1;
        let dir = root.0.join(format!("n{id}"));
        let mut cfg = ControlPlaneConfig::new(id, addrs[&id].clone(), dir);
        for (peer_id, addr) in &addrs {
            cfg = cfg.with_peer(*peer_id, addr.clone());
        }
        cfg = cfg.with_token(Some("raft-secret".to_string())).with_tls(
            server_config(),
            client_config(),
            None,
        );
        cfg.snapshot_after_entries = 8;
        // Keep leadership stable when the full workspace suite saturates CPU;
        // stagger per-node deadlines because OsEnv RNG seeds are deterministic.
        cfg.election_timeout_min_ms = 1000 + id * 300;
        cfg.election_timeout_max_ms = cfg.election_timeout_min_ms + 200;
        let node =
            ControlPlaneNode::start_on(cfg, listeners.remove(0), Arc::new(AtomicBool::new(false)))
                .expect("start TLS control node");
        nodes.push(node);
    }
    let all_addrs: Vec<String> = addrs.values().cloned().collect();
    let client = ControlPlaneClient::new(
        all_addrs.clone(),
        Some("raft-secret".to_string()),
        Duration::from_secs(3),
    )
    .unwrap()
    .with_tls(client_config(), None);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if client.metadata().is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "TLS control plane did not elect leader"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Under heavy parallel test load election timers can briefly churn; retry
    // until the leader commits (or report the last error on timeout).
    loop {
        match client.allocate_txn_id() {
            Ok(_) => break,
            Err(err) => {
                assert!(
                    Instant::now() < deadline,
                    "TLS control plane allocate failed: {err}"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    // A plaintext client must not be able to talk to the TLS listener.
    let plain = ControlPlaneClient::new(
        vec![all_addrs[0].clone()],
        Some("raft-secret".to_string()),
        Duration::from_millis(150),
    )
    .unwrap();
    assert!(plain.status().is_err());

    // Partial TLS configuration is rejected before binding.
    let mut partial = ControlPlaneConfig::new(1, "127.0.0.1:0", root.0.join("partial"));
    partial.tls_server = Some(server_config());
    assert!(partial
        .validate()
        .unwrap_err()
        .contains("both tls_server and tls_client"));

    for node in &mut nodes {
        node.stop();
    }
}

#[test]
fn shard_replica_server_and_replicator_are_tls_only() {
    let root = TempDir::new("replica");
    let replica_dir = root.0.join("replica");
    fs::create_dir_all(&replica_dir).unwrap();
    let mut replica = ShardReplicaServer::start_with_shutdown(
        ShardReplicaConfig {
            shard_index: 0,
            listen_addr: "127.0.0.1:0".to_string(),
            data_dir: replica_dir,
            token: Some("repl-secret".to_string()),
            tls_server: Some(server_config()),
        },
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let addr = replica.local_addr().to_string();

    // Plaintext status/sync is rejected by the TLS-only replica listener.
    assert!(shard_replica_status(&addr, Some("repl-secret"), Duration::from_secs(1)).is_err());
    assert!(shard_replica_status_with_tls(
        &addr,
        Some("wrong"),
        Duration::from_secs(1),
        Some(&client_config()),
        None
    )
    .is_err());
    assert!(shard_replica_status_with_tls(
        &addr,
        Some("repl-secret"),
        Duration::from_secs(1),
        Some(&client_config()),
        None
    )
    .is_ok());

    let primary_dir = root.0.join("primary");
    let coord_dir = root.0.join("coord");
    fs::create_dir_all(&primary_dir).unwrap();
    fs::create_dir_all(&coord_dir).unwrap();
    let replicator = Arc::new(
        TcpShardReplicator::new(
            vec![vec![addr.clone()]],
            Some("repl-secret".to_string()),
            Duration::from_secs(2),
        )
        .unwrap()
        .with_tls(client_config(), None),
    );
    let mut cluster: SqlShardCluster<OsEnv> =
        SqlShardCluster::open_disk_dirs(&[primary_dir], &[coord_dir]).unwrap();
    cluster.attach_shard_replication(replicator);
    cluster
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        .unwrap();
    cluster
        .execute_sql("INSERT INTO items VALUES (1, 42)")
        .unwrap();
    let primary_lsn = cluster.shard_engine(0).unwrap().store().latest_lsn();
    let (replica_lsn, _) = shard_replica_status_with_tls(
        &addr,
        Some("repl-secret"),
        Duration::from_secs(1),
        Some(&client_config()),
        None,
    )
    .unwrap();
    assert_eq!(primary_lsn, replica_lsn);
    replica.stop();
}
