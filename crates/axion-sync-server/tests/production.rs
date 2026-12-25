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
    load_snapshot, mirror_commit, reconcile, SqlSyncMirror, SyncBridgeError, SYNC_META_TABLE,
    SYNC_ROWS_TABLE,
};
use axion_sync_server::{SyncServer, SyncServerConfig, SyncTls};
use axion_sync::{
    encode_message, CommitUnit, NodeId, RowImage, RowKey, RowPatch, SchemaVersion, SyncMessage,
    TxId, TxTime,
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
