use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axion_crypto::{CryptoAlgorithm, ENCRYPTED_FILE_MAGIC};
use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_sync_server::bridge::{
    load_full_snapshot, load_snapshot, mirror_commit, reconcile, SqlSyncMirror, SyncBridgeError,
    SYNC_META_TABLE, SYNC_ROWS_TABLE, SYNC_STATE_TABLE,
};
use axion_sync_server::{
    SyncMirror, SyncServer, SyncServerConfig, SyncStateSnapshot, SyncTls,
};
use axion_sync::{
    encode_message, Binding, CommitUnit, NodeId, QueryShape, QuerySpec, RowImage, RowKey,
    RowPatch, SchemaVersion, SyncAuthority, SyncMessage, TxId, TxTime,
};

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axion_sync_prod_{tag}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn batch(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

fn commit_msg(title: &str) -> Vec<u8> {
    encode_message(&SyncMessage::Commit(CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([7; 16]),
        },
        schema_version: SchemaVersion(1),
        patches: vec![
            RowPatch::new(RowKey::new("todos", b"1".to_vec()))
                .set("title", axion_schema::Value::Text(title.into())),
        ],
        read_proofs: Vec::new(),
    }))
}

fn image(seq: u64, title: &str) -> RowImage {
    let mut cells = std::collections::BTreeMap::new();
    cells.insert(
        "title".to_string(),
        axion_schema::Value::Text(title.to_string()),
    );
    RowImage {
        key: RowKey::new("todos", b"1".to_vec()),
        seq,
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([7; 16]),
        },
        schema_version: SchemaVersion(1),
        cells,
        deleted: false,
    }
}

fn request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
    auth: Option<&str>,
) -> (String, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let auth_header = auth
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or(response.len())
        .saturating_add(4);
    let (head, body) = if split <= response.len() {
        (
            String::from_utf8_lossy(&response[..split]).into_owned(),
            response[split..].to_vec(),
        )
    } else {
        (String::from_utf8_lossy(&response).into_owned(), Vec::new())
    };
    (head, body)
}

#[test]
fn bearer_auth_protects_endpoints_but_health_is_public_and_token_redacted() {
    let dir = temp_dir("auth");
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        auth_token: Some("s3cret-token".to_string()),
        ..SyncServerConfig::default()
    };
    let debug = format!("{config:?}");
    assert!(!debug.contains("s3cret-token"), "{debug}");
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();

    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":0}"#);

    let sync_body = batch(&[encode_message(&SyncMessage::GetPolicies)]);
    let (head, _) = request(addr, "POST", "/sync", &sync_body, None);
    assert!(head.starts_with("HTTP/1.1 401 Unauthorized"), "{head}");
    let (head, _) = request(addr, "POST", "/sync", &sync_body, Some("wrong"));
    assert!(head.starts_with("HTTP/1.1 401 Unauthorized"), "{head}");
    let (head, _) = request(addr, "POST", "/sync", &sync_body, Some("s3cret-token"));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");

    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn non_loopback_without_token_or_tls_fails_closed() {
    let dir = temp_dir("nonloopback");
    let config = SyncServerConfig {
        addr: "0.0.0.0:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        ..SyncServerConfig::default()
    };
    let err = SyncServer::bind(config).err().expect("must fail closed");
    assert!(
        err.to_string().contains("non-loopback"),
        "{err}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn encrypted_store_requires_correct_key_and_protects_authority_and_search() {
    let dir = temp_dir("encrypted");
    let key = [0x5a; 32];
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        data_key: Some(key),
        data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let commit = batch(&[commit_msg("top-secret-title")]);
    let (head, _) = request(addr, "POST", "/sync", &commit, None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let search = batch(&[]); // unused; exercise JSON endpoint separately
    let _ = search;
    let index_body = r#"{"index":"notes"}"#;
    let (head, _) = request(addr, "POST", "/search/index", index_body.as_bytes(), None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    server.stop().unwrap();

    let data = dir.join("data");
    assert!(data.join(".axion-sync-encrypted").exists());
    let mut saw_authority = false;
    let mut saw_search = false;
    for entry in fs::read_dir(&data).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let bytes = fs::read(entry.path()).unwrap();
        if name.starts_with("sync_auth.") {
            saw_authority = true;
            assert!(bytes.starts_with(&ENCRYPTED_FILE_MAGIC.to_le_bytes()), "{name}");
            assert!(!bytes.windows(9).any(|w| w == b"top-secret"));
        }
        if name.starts_with("search_") && name.ends_with(".snap") {
            saw_search = true;
            assert!(bytes.starts_with(&ENCRYPTED_FILE_MAGIC.to_le_bytes()), "{name}");
        }
    }
    assert!(saw_authority && saw_search);

    // No key: fail closed, no plaintext fallback.
    let no_key = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: data.clone(),
        static_root: dir.clone(),
        ..SyncServerConfig::default()
    };
    let err = SyncServer::bind(no_key).err().expect("must fail closed");
    assert!(err.to_string().contains("encrypted"), "{err}");
    // Wrong key fails authentication.
    let wrong = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: data.clone(),
        static_root: dir.clone(),
        data_key: Some([0x11; 32]),
        ..SyncServerConfig::default()
    };
    assert!(SyncServer::bind(wrong).is_err());
    // Correct key reopens.
    let good = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: data.clone(),
        static_root: dir.clone(),
        data_key: Some(key),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(good).unwrap();
    let (head, body) = request(server.local_addr(), "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":1}"#);
    let (head, body) = request(server.local_addr(), "GET", "/search/indexes", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(String::from_utf8_lossy(&body).contains("notes"));
    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn encrypted_store_refuses_legacy_plaintext_dir_and_marker_downgrade() {
    let dir = temp_dir("downgrade");
    let data = dir.join("data");
    let plain = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: data.clone(),
        static_root: dir.clone(),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(plain).unwrap();
    let (head, _) = request(
        server.local_addr(),
        "POST",
        "/sync",
        &batch(&[commit_msg("plain")]),
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    server.stop().unwrap();
    assert!(!data.join(".axion-sync-encrypted").exists());
    let encrypted = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: data.clone(),
        static_root: dir.clone(),
        data_key: Some([9; 32]),
        ..SyncServerConfig::default()
    };
    let err = SyncServer::bind(encrypted).err().expect("must fail closed");
    assert!(err.to_string().contains("plaintext"), "{err}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tls_listener_serves_https_and_rejects_plaintext() {
    let dir = temp_dir("tls");
    let cert_path = dir.join("server_cert.pem");
    let key_path = dir.join("server_key.pem");
    fs::write(
        &cert_path,
        include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem"),
    )
    .unwrap();
    fs::write(
        &key_path,
        include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem"),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let tls = SyncTls::from_files(&cert_path, &key_path).unwrap();
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        tls: Some(tls),
        auth_token: Some("tok".into()),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();

    let ca = include_bytes!("../../axion-pgwire/tests/fixtures/ca_cert.pem");
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut &ca[..]) {
        roots.add(cert.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let client_config = Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    );
    let server_name = rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    let conn = rustls::ClientConnection::new(client_config, server_name).unwrap();
    let tcp = TcpStream::connect(addr).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut stream = rustls::StreamOwned::new(conn, tcp);
    stream
        .write_all(
            b"GET /health HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
    stream.flush().unwrap();
    let mut response = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => response.extend_from_slice(&buf[..n]),
            Err(_) => break,
        }
    }
    assert!(
        String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200 OK"),
        "{}",
        String::from_utf8_lossy(&response)
    );

    // Plaintext HTTP to the TLS listener must not receive an HTTP 200.
    let mut plain = TcpStream::connect(addr).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let _ = plain.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let mut raw = Vec::new();
    let _ = plain.read_to_end(&mut raw);
    assert!(!String::from_utf8_lossy(&raw).contains("HTTP/1.1 200"));

    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bridge_mirrors_commits_to_sql_and_restores_authority_from_sql_snapshot() {
    let dir = temp_dir("bridge");
    let sync_dir = dir.join("sync");
    let sql_env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(sql_env, "axion").unwrap(),
    ));
    let mirror = Arc::new(SqlSyncMirror::new(Arc::clone(&engine), None, false));
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror.clone()),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let (head, _) = request(
        server.local_addr(),
        "POST",
        "/sync",
        &batch(&[commit_msg("mirrored-title")]),
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    {
        let guard = engine.lock().unwrap();
        let snap = load_snapshot(&*guard).unwrap().unwrap();
        assert_eq!(snap.seq, 1);
        assert_eq!(snap.rows.len(), 1);
        assert_eq!(
            snap.rows[0].cells.get("title"),
            Some(&axion_schema::Value::Text("mirrored-title".into()))
        );
        assert!(guard.get_table(SYNC_ROWS_TABLE).is_ok());
        assert!(guard.get_table(SYNC_META_TABLE).is_ok());
    }
    server.stop().unwrap();

    // Reopen with same SQL mirror: no divergence, seq stays 1.
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror.clone()),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let (_, body) = request(server.local_addr(), "GET", "/health", &[], None);
    assert_eq!(body, br#"{"ok":true,"seq":1}"#);
    server.stop().unwrap();

    // Lose the sync authority dir but keep the SQL mirror: restore from SQL.
    fs::remove_dir_all(&sync_dir).unwrap();
    let mirror2 = Arc::new(SqlSyncMirror::new(Arc::clone(&engine), None, false));
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror2),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":1}"#);
    let read = encode_message(&SyncMessage::Read { since: None });
    let (head, body) = request(addr, "POST", "/sync", &batch(&[read]), None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(body
        .windows(b"mirrored-title".len())
        .any(|w| w == b"mirrored-title"));
    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bridge_corruption_and_divergence_fail_closed() {
    let dir = temp_dir("bridge_corrupt");
    let env = OsEnv::new(dir.join("sql")).unwrap();
    let mut engine = TableEngine::open_owned(env, "axion").unwrap();
    reconcile(&mut engine, 1, &[image(1, "ok")]).unwrap();
    // Corrupt stored image blob.
    let rows = engine.scan_table(SYNC_ROWS_TABLE).unwrap();
    let mut bad = rows[0].clone();
    bad[5] = axion_schema::Value::Blob(b"not-a-sync-image".to_vec());
    engine
        .update_rows_by_pk(SYNC_ROWS_TABLE, vec![(rows[0].clone(), bad)])
        .unwrap();
    let err = load_snapshot(&engine).unwrap_err();
    assert!(matches!(err, SyncBridgeError::Corrupt(_)), "{err}");
    // Mirror commit on corrupted mirror fails closed.
    assert!(mirror_commit(&mut engine, 2, &[image(2, "next")]).is_err());

    // Non-empty authority at seq 1 with SQL mirror ahead at seq 5 must fail bind.
    let sync_auth_dir = dir.join("sync");
    let plain = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_auth_dir.clone(),
        static_root: dir.clone(),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(plain).unwrap();
    let (head, _) = request(
        server.local_addr(),
        "POST",
        "/sync",
        &batch(&[commit_msg("authority")]),
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    server.stop().unwrap();
    let env2 = OsEnv::new(dir.join("sql2")).unwrap();
    let engine2 = Arc::new(Mutex::new(
        TableEngine::open_owned(env2, "axion").unwrap(),
    ));
    {
        let mut guard = engine2.lock().unwrap();
        reconcile(&mut guard, 5, &[image(5, "ahead")]).unwrap();
    }
    let mirror = Arc::new(SqlSyncMirror::new(Arc::clone(&engine2), None, false));
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_auth_dir,
        static_root: dir.clone(),
        mirror: Some(mirror),
        ..SyncServerConfig::default()
    };
    let err = SyncServer::bind(config).err().expect("must fail closed");
    assert!(err.to_string().contains("ahead"), "{err}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bridge_rows_are_covered_by_sql_backup_and_restore() {
    use axion_backup::{backup_table_engine_owned, restore_backup, BackupOptions, RestoreOptions};
    let dir = temp_dir("bridge_backup");
    let engine_env = OsEnv::new(dir.join("sql")).unwrap();
    let mut engine = TableEngine::open_owned(engine_env, "axion").unwrap();
    reconcile(&mut engine, 1, &[image(1, "backup-me")]).unwrap();
    let mut repo = OsEnv::new(dir.join("repo")).unwrap();
    backup_table_engine_owned(&mut engine, &mut repo, "repo", &BackupOptions::default()).unwrap();
    let mut target_env = OsEnv::new(dir.join("restored")).unwrap();
    restore_backup(
        &mut repo,
        "repo",
        &mut target_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    let restored = TableEngine::open(&mut target_env, "axion").unwrap();
    let snap = load_snapshot(&restored).unwrap().unwrap();
    assert_eq!(snap.seq, 1);
    assert_eq!(
        snap.rows[0].cells.get("title"),
        Some(&axion_schema::Value::Text("backup-me".into()))
    );
    let _ = fs::remove_dir_all(&dir);
}

struct RecordingReplicator {
    frames: Mutex<Vec<axion_storage::WalFrame>>,
    fail: bool,
}

impl axion_sync_server::bridge::WalReplicator for RecordingReplicator {
    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        if self.fail {
            return Err("replication quorum failed".into());
        }
        self.frames.lock().unwrap().extend_from_slice(frames);
        Ok(())
    }
}

#[test]
fn bridge_captures_and_replicates_wal_frames_and_read_only_fails_closed() {
    let dir = temp_dir("bridge_wal");
    let env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(env, "axion").unwrap(),
    ));
    let replicator = Arc::new(RecordingReplicator {
        frames: Mutex::new(Vec::new()),
        fail: false,
    });
    let mirror = Arc::new(SqlSyncMirror::new(
        Arc::clone(&engine),
        Some(replicator.clone()),
        false,
    ));
    mirror.reconcile(1, &[image(1, "wal")]).unwrap();
    let captured = replicator.frames.lock().unwrap().len();
    assert!(captured > 0, "mirror writes must emit HA WAL frames");

    let failing = Arc::new(SqlSyncMirror::new(
        Arc::clone(&engine),
        Some(Arc::new(RecordingReplicator {
            frames: Mutex::new(Vec::new()),
            fail: true,
        })),
        false,
    ));
    assert!(failing.apply(2, &[image(2, "next")]).is_err());

    let read_only = SqlSyncMirror::new(Arc::clone(&engine), None, true);
    assert!(read_only.apply(2, &[image(2, "next")]).is_err());
    assert!(read_only.reconcile(1, &[]).is_err());
    let _ = fs::remove_dir_all(&dir);
}


fn commit_msg_at(title: &str, time: u64, node: u8) -> Vec<u8> {
    encode_message(&SyncMessage::Commit(CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(time, 0),
            node: NodeId([node; 16]),
        },
        schema_version: SchemaVersion(1),
        patches: vec![
            RowPatch::new(RowKey::new("todos", b"1".to_vec()))
                .set("title", axion_schema::Value::Text(title.into())),
        ],
        read_proofs: Vec::new(),
    }))
}

#[test]
fn full_bridge_mirrors_history_queries_search_and_restores_everything() {
    let dir = temp_dir("bridge_full");
    let sync_dir = dir.join("sync");
    let sql_env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(sql_env, "axion").unwrap(),
    ));
    let mirror = Arc::new(SqlSyncMirror::new(Arc::clone(&engine), None, false));
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror.clone()),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let (head, _) = request(
        addr,
        "POST",
        "/sync",
        &batch(&[commit_msg_at("v1", 1, 7), commit_msg_at("v2", 2, 8)]),
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");

    let group = NodeId([4; 16]);
    let spec = QuerySpec::new(
        QueryShape::new("todos", SchemaVersion(1)).filter_eq(
            "title",
            axion_schema::Value::Text("v2".into()),
        ),
        Binding::new(),
    );
    let desired = encode_message(&SyncMessage::SetDesired {
        group_id: group,
        queries: vec![spec.clone()],
    });
    let subscribe = encode_message(&SyncMessage::Subscribe {
        group_id: group,
        query: spec.clone(),
        since: None,
    });
    let (head, _) = request(addr, "POST", "/sync", &batch(&[desired, subscribe]), None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");

    let (head, _) = request(
        addr,
        "POST",
        "/search/index",
        br#"{"index":"notes"}"#,
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let (head, _) = request(
        addr,
        "POST",
        "/search/upsert",
        br#"{"index":"notes","id":"d1","text":"durable search snapshot"}"#,
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");

    {
        let guard = engine.lock().unwrap();
        let snap = load_full_snapshot(&*guard).unwrap().unwrap();
        assert_eq!(snap.seq, 2);
        assert_eq!(snap.rows.len(), 1);
        assert_eq!(snap.search.len(), 1);
        assert_eq!(snap.search[0].0, "notes");
        let state = snap.state.as_ref().unwrap();
        assert!(state.keys().any(|k| k.starts_with(b"a:hist:")));
        assert!(state.keys().any(|k| k.starts_with(b"a:commit:")));
        assert!(state.keys().any(|k| k.starts_with(b"a:cvr:")));
        assert!(guard.get_table(SYNC_STATE_TABLE).is_ok());
    }
    server.stop().unwrap();

    // Lose the whole sync subtree; SQL mirror alone must restore history,
    // dedupe/CVR metadata, rows/seq, and search snapshots.
    fs::remove_dir_all(&sync_dir).unwrap();
    let mirror2 = Arc::new(SqlSyncMirror::new(Arc::clone(&engine), None, false));
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror2),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":2}"#);
    let (head, body) = request(
        addr,
        "POST",
        "/search/query",
        br#"{"index":"notes","text":"durable"}"#,
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(String::from_utf8_lossy(&body).contains("\"id\":\"d1\""), "{}", String::from_utf8_lossy(&body));
    server.stop().unwrap();

    let mut env = OsEnv::new(sync_dir.clone()).unwrap();
    let mut authority = SyncAuthority::open(&mut env, "sync_auth").unwrap();
    assert_eq!(authority.seq(), 2);
    assert_eq!(
        authority
            .history(&RowKey::new("todos", b"1".to_vec()))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(authority.desired_queries(&group).unwrap(), vec![spec.clone()]);
    assert_eq!(
        authority.query_cursor(&group, &spec.key()).unwrap(),
        Some(2)
    );
    let replay = authority
        .commit(CommitUnit {
            tx_id: TxId {
                time: TxTime::pack(2, 0),
                node: NodeId([8; 16]),
            },
            schema_version: SchemaVersion(1),
            patches: vec![RowPatch::new(RowKey::new("todos", b"1".to_vec()))
                .set("title", axion_schema::Value::Text("v2".into()))],
            read_proofs: Vec::new(),
        })
        .unwrap();
    assert_eq!(replay.fate, axion_sync::Fate::Accepted { seq: 2 });
    let _ = fs::remove_dir_all(&dir);
}

struct FailOnceMirror {
    inner: Arc<SqlSyncMirror<OsEnv>>,
    fail_apply: std::sync::atomic::AtomicBool,
}

impl SyncMirror for FailOnceMirror {
    fn load_snapshot(&self) -> Result<Option<(u64, Vec<RowImage>)>, String> {
        self.inner.load_snapshot()
    }
    fn reconcile(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        self.inner.reconcile(seq, rows)
    }
    fn apply(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        self.inner.apply(seq, rows)
    }
    fn load_state_snapshot(&self) -> Result<Option<SyncStateSnapshot>, String> {
        self.inner.load_state_snapshot()
    }
    fn reconcile_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        self.inner.reconcile_state(snapshot)
    }
    fn apply_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        if self.fail_apply.swap(false, Ordering::SeqCst) {
            return Err("injected mirror apply failure".to_string());
        }
        self.inner.apply_state(snapshot)
    }
    fn ensure_writable(&self) -> Result<(), String> {
        self.inner.ensure_writable()
    }
}

#[test]
fn mirror_apply_failure_recovers_automatically_on_next_request_without_restart() {
    let dir = temp_dir("mirror_recover");
    let sync_dir = dir.join("sync");
    let sql_env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(sql_env, "axion").unwrap(),
    ));
    let inner = Arc::new(SqlSyncMirror::new(Arc::clone(&engine), None, false));
    let mirror = Arc::new(FailOnceMirror {
        inner,
        fail_apply: std::sync::atomic::AtomicBool::new(true),
    });
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.clone(),
        static_root: dir.clone(),
        mirror: Some(mirror),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let (head, _) = request(addr, "POST", "/sync", &batch(&[commit_msg("accepted")]), None);
    assert!(head.starts_with("HTTP/1.1 500 Internal Server Error"), "{head}");
    assert!(sync_dir.join(".axion-sync-mirror.pending").exists());
    {
        let guard = engine.lock().unwrap();
        // SQL mirror is still at the initial empty seq until recovery.
        let snap = load_snapshot(&*guard).unwrap().unwrap();
        assert_eq!(snap.seq, 0);
        assert!(snap.rows.is_empty());
    }
    // Next request triggers automatic reconcile from durable authority state.
    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":1}"#);
    assert!(!sync_dir.join(".axion-sync-mirror.pending").exists());
    {
        let guard = engine.lock().unwrap();
        let snap = load_full_snapshot(&*guard).unwrap().unwrap();
        assert_eq!(snap.seq, 1);
        assert_eq!(snap.rows.len(), 1);
    }
    // Further commits apply normally through the recovered mirror.
    let (head, _) = request(
        addr,
        "POST",
        "/sync",
        &batch(&[commit_msg_at("second", 2, 9)]),
        None,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":2}"#);
    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sync_mtls_verifies_client_certs_and_tls_hot_reload_swaps_listener() {
    let dir = temp_dir("mtls");
    let cert_path = dir.join("server_cert.pem");
    let key_path = dir.join("server_key.pem");
    let ca_path = dir.join("ca_cert.pem");
    let wrong_ca_path = dir.join("wrong_ca.pem");
    fs::write(
        &cert_path,
        include_bytes!("../../axion-ha/tests/fixtures/server_cert.pem"),
    )
    .unwrap();
    fs::write(
        &key_path,
        include_bytes!("../../axion-ha/tests/fixtures/server_key.pem"),
    )
    .unwrap();
    fs::write(
        &ca_path,
        include_bytes!("../../axion-ha/tests/fixtures/ca_cert.pem"),
    )
    .unwrap();
    fs::write(
        &wrong_ca_path,
        include_bytes!("../../axion-ha/tests/fixtures/wrong_ca_cert.pem"),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert!(SyncTls::from_pem_with_client_auth(
        include_bytes!("../../axion-ha/tests/fixtures/server_cert.pem"),
        include_bytes!("../../axion-ha/tests/fixtures/server_key.pem"),
        None,
        true
    )
    .is_err());
    assert!(SyncTls::from_files_with_client_auth(&cert_path, &key_path, Some(&wrong_ca_path), true)
        .is_ok());

    let tls =
        SyncTls::from_files_with_client_auth(&cert_path, &key_path, Some(&ca_path), true).unwrap();
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        tls: Some(tls),
        auth_token: Some("tok".into()),
        ..SyncServerConfig::default()
    };
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();

    let ca = include_bytes!("../../axion-ha/tests/fixtures/ca_cert.pem");
    let client_cert = include_bytes!("../../axion-ha/tests/fixtures/client_cert.pem");
    let client_key = include_bytes!("../../axion-ha/tests/fixtures/client_key.pem");
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut &ca[..]) {
        roots.add(cert.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let make_client = |with_identity: bool| -> Arc<rustls::ClientConfig> {
        let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone());
        let cfg = if with_identity {
            let certs: Vec<_> = rustls_pemfile::certs(&mut &client_cert[..])
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let key = rustls_pemfile::private_key(&mut &client_key[..])
                .unwrap()
                .unwrap();
            builder.with_client_auth_cert(certs, key).unwrap()
        } else {
            builder.with_no_client_auth()
        };
        Arc::new(cfg)
    };
    let server_name = rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    let https_get_health = |client_cfg: Arc<rustls::ClientConfig>| -> String {
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let conn = rustls::ClientConnection::new(client_cfg, server_name.clone());
        let Ok(conn) = conn else { return String::new() };
        let mut stream = rustls::StreamOwned::new(conn, tcp);
        let _ = stream.write_all(
            b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        let _ = stream.flush();
        let mut response = Vec::new();
        let mut buf = [0u8; 512];
        for _ in 0..8 {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => response.extend_from_slice(&buf[..n]),
                Err(_) => break,
            }
        }
        String::from_utf8_lossy(&response).into_owned()
    };
    assert!(!https_get_health(make_client(false)).contains("200 OK"));
    assert!(https_get_health(make_client(true)).contains("200 OK"));

    // Wrong CA rejects the client certificate.
    let wrong_tls = SyncTls::from_files_with_client_auth(
        &cert_path,
        &key_path,
        Some(&wrong_ca_path),
        true,
    )
    .unwrap();
    server.reload_tls(Some(wrong_tls)).unwrap();
    assert!(!https_get_health(make_client(true)).contains("200 OK"));

    // Hot reload back to valid CA, then remove TLS entirely for new connections.
    let good_tls =
        SyncTls::from_files_with_client_auth(&cert_path, &key_path, Some(&ca_path), true).unwrap();
    server.reload_tls(Some(good_tls)).unwrap();
    assert!(https_get_health(make_client(true)).contains("200 OK"));
    server.reload_tls(None).unwrap();
    let (head, body) = request(addr, "GET", "/health", &[], None);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, br#"{"ok":true,"seq":0}"#);
    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sync_failed_auth_lockout_returns_429_and_is_bounded() {
    let dir = temp_dir("auth_limit");
    let config = SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: dir.join("data"),
        static_root: dir.clone(),
        auth_token: Some("correct-token".into()),
        auth_max_failures: 2,
        auth_failure_window_secs: 60,
        auth_lockout_secs: 60,
        ..SyncServerConfig::default()
    };
    let debug = format!("{config:?}");
    assert!(!debug.contains("correct-token"), "{debug}");
    let mut server = SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let sync_body = batch(&[encode_message(&SyncMessage::GetPolicies)]);
    for _ in 0..2 {
        let (head, _) = request(addr, "POST", "/sync", &sync_body, Some("wrong"));
        assert!(head.starts_with("HTTP/1.1 401 Unauthorized"), "{head}");
    }
    let (head, body) = request(addr, "POST", "/sync", &sync_body, Some("correct-token"));
    assert!(head.starts_with("HTTP/1.1 429 Too Many Requests"), "{head}");
    assert!(head.contains("Retry-After:"), "{head}");
    assert!(String::from_utf8_lossy(&body).contains("retry_after"));
    server.stop().unwrap();
    let _ = fs::remove_dir_all(&dir);
}


#[test]
fn bridge_detects_state_search_tamper_and_partial_tables() {
    let dir = temp_dir("bridge_tamper");
    let env = OsEnv::new(dir.join("sql")).unwrap();
    let mut engine = TableEngine::open_owned(env, "axion").unwrap();
    let mut state = std::collections::BTreeMap::new();
    state.insert(b"a:meta:seq".to_vec(), 0u64.to_le_bytes().to_vec());
    let snapshot = SyncStateSnapshot {
        seq: 0,
        rows: Vec::new(),
        state: Some(state),
        search: Vec::new(),
    };
    axion_sync_server::bridge::reconcile_full(&mut engine, &snapshot).unwrap();
    let state_rows = engine.scan_table(SYNC_STATE_TABLE).unwrap();
    let mut bad = state_rows[0].clone();
    bad[2] = axion_schema::Value::Blob(b"tampered".to_vec());
    engine
        .update_rows_by_pk(SYNC_STATE_TABLE, vec![(state_rows[0].clone(), bad)])
        .unwrap();
    let err = load_full_snapshot(&engine).unwrap_err();
    assert!(matches!(err, SyncBridgeError::Corrupt(_)), "{err}");

    // Missing bridge meta table with state/search present is partial state.
    let env2 = OsEnv::new(dir.join("sql2")).unwrap();
    let mut engine2 = TableEngine::open_owned(env2, "axion").unwrap();
    axion_sync_server::bridge::reconcile_full(&mut engine2, &snapshot).unwrap();
    engine2.drop_table("axion_sync_bridge_meta", false).unwrap();
    let err = load_full_snapshot(&engine2).unwrap_err();
    assert!(
        matches!(err, SyncBridgeError::Corrupt(_)),
        "{err}"
    );
    let _ = fs::remove_dir_all(&dir);
}

struct FailOnceReplicator {
    frames: Mutex<Vec<axion_storage::WalFrame>>,
    fail_next: std::sync::atomic::AtomicBool,
}

impl axion_sync_server::bridge::WalReplicator for FailOnceReplicator {
    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err("injected replication failure".into());
        }
        self.frames.lock().unwrap().extend_from_slice(frames);
        Ok(())
    }
}

#[test]
fn bridge_retries_failed_wal_replication_before_clearing_degraded_state() {
    let dir = temp_dir("bridge_repl_retry");
    let env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(env, "axion").unwrap(),
    ));
    let replicator = Arc::new(FailOnceReplicator {
        frames: Mutex::new(Vec::new()),
        fail_next: std::sync::atomic::AtomicBool::new(false),
    });
    let mirror = SqlSyncMirror::new(Arc::clone(&engine), Some(replicator.clone()), false);
    mirror.reconcile(0, &[]).unwrap();
    replicator.frames.lock().unwrap().clear();
    replicator
        .fail_next
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(mirror.apply(1, &[image(1, "first")]).is_err());
    assert!(replicator.frames.lock().unwrap().is_empty());
    // Retry drains the pending outbox and clears the error without re-applying.
    mirror.apply(1, &[image(1, "first")]).unwrap();
    assert!(!replicator.frames.lock().unwrap().is_empty());
    let _ = fs::remove_dir_all(&dir);
}


#[test]
fn full_bridge_state_search_is_covered_by_backup_and_wal_capture() {
    use axion_backup::{backup_table_engine_owned, restore_backup, BackupOptions, RestoreOptions};
    let dir = temp_dir("bridge_full_backup");
    let env = OsEnv::new(dir.join("sql")).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(env, "axion").unwrap(),
    ));
    let replicator = Arc::new(RecordingReplicator {
        frames: Mutex::new(Vec::new()),
        fail: false,
    });
    let mirror = SqlSyncMirror::new(
        Arc::clone(&engine),
        Some(replicator.clone()),
        false,
    );
    let mut state = std::collections::BTreeMap::new();
    state.insert(b"a:meta:seq".to_vec(), 1u64.to_le_bytes().to_vec());
    state.insert(b"a:hist:test".to_vec(), b"history-bytes".to_vec());
    let snapshot = SyncStateSnapshot {
        seq: 1,
        rows: vec![image(1, "backup-full")],
        state: Some(state.clone()),
        search: vec![("notes".to_string(), b"search-snapshot-bytes".to_vec())],
    };
    mirror.reconcile_state(&snapshot).unwrap();
    assert!(!replicator.frames.lock().unwrap().is_empty());
    let mut guard = engine.lock().unwrap();
    let mut repo = OsEnv::new(dir.join("repo")).unwrap();
    backup_table_engine_owned(&mut guard, &mut repo, "repo", &BackupOptions::default()).unwrap();
    let mut target_env = OsEnv::new(dir.join("restored")).unwrap();
    restore_backup(
        &mut repo,
        "repo",
        &mut target_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    let restored = TableEngine::open(&mut target_env, "axion").unwrap();
    let restored_snapshot = load_full_snapshot(&restored).unwrap().unwrap();
    assert_eq!(restored_snapshot, snapshot);
    let _ = fs::remove_dir_all(&dir);
}
