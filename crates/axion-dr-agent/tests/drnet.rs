use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use axion_backup::{
    backup_table_engine, decode_manifest_bytes, list_backups, verify_backup, BackupOptions,
    BackupResult,
};
use axion_crypto::{EncryptedEnv, FileKeyProvider};
use axion_dr_agent::{
    health_check, promote, verify_local_repo, AgentError, BackupKeys, PrimaryConfig, PrimaryServer,
    PromoteConfig, Standby, StandbyConfig,
};
use axion_hal::{crc32c, OsEnv};
use axion_schema::{QueryResult, TableEngine, Value};

const TOKEN: &str = "test-dr-secret";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "axion-dr-agent-test-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn init_source(data_dir: &Path) -> (OsEnv, TableEngine<OsEnv>) {
    let mut env = OsEnv::new(data_dir.to_path_buf()).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    insert_item(&mut engine, 1, "one");
    insert_item(&mut engine, 2, "two");
    (env, engine)
}

fn insert_item(engine: &mut TableEngine<OsEnv>, id: i64, name: &str) {
    engine
        .execute_sql(&format!(
            "INSERT INTO items (id, name) VALUES ({id}, '{name}');"
        ))
        .unwrap();
}

fn make_backup(
    env: &mut OsEnv,
    engine: &mut TableEngine<OsEnv>,
    repo_dir: &Path,
    options: BackupOptions,
) -> BackupResult {
    let mut repo_env = OsEnv::new(repo_dir.to_path_buf()).unwrap();
    backup_table_engine(env, engine, &mut repo_env, "", &options).unwrap()
}

fn query_ids(data_dir: &Path) -> Vec<i64> {
    let mut env = OsEnv::new(data_dir.to_path_buf()).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(v) => v,
                other => panic!("unexpected value {other:?}"),
            })
            .collect(),
        other => panic!("unexpected result {other:?}"),
    }
}

fn plain_standby(addr: SocketAddr, repo: &Path, state: &Path) -> Standby {
    let mut config = StandbyConfig::new(addr.to_string(), TOKEN, repo, state);
    config.connect_timeout = Duration::from_secs(2);
    config.io_timeout = Duration::from_secs(5);
    config.interval = Duration::from_millis(50);
    config.backoff_base = Duration::from_millis(10);
    config.backoff_max = Duration::from_millis(50);
    Standby::new(config)
}

fn start_primary(repo: &Path) -> PrimaryServer {
    let mut config = PrimaryConfig::new(repo, "127.0.0.1:0", TOKEN);
    config.io_timeout = Duration::from_secs(5);
    PrimaryServer::start(config).unwrap()
}

fn repo_files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if entry.path().is_file() {
                out.insert(name, fs::read(entry.path()).unwrap());
            }
        }
    }
    out
}

fn manifest_path(repo: &Path, id: u64) -> PathBuf {
    repo.join("manifests").join(format!("{id:016}.manifest"))
}

fn referenced_blob(repo: &Path, id: u64) -> (String, Vec<u8>) {
    let raw = fs::read(manifest_path(repo, id)).unwrap();
    let manifest = decode_manifest_bytes(&raw).unwrap();
    let blob = manifest.files[0].blob.clone();
    let bytes = fs::read(repo.join("blobs").join(&blob)).unwrap();
    (blob, bytes)
}

#[test]
fn full_and_incremental_replication_health_and_promotion() {
    let tmp = TempDir::new("full");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let promote_dir = tmp.join("promote");

    let (mut env, mut engine) = init_source(&data);
    let b1 = make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    assert_eq!(b1.manifest.backup_id, 1);
    insert_item(&mut engine, 3, "three");
    let b2 = make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions {
            incremental: true,
            ..BackupOptions::default()
        },
    );
    assert_eq!(b2.manifest.backup_id, 2);
    drop(engine);

    let server = start_primary(&primary_repo);
    let addr = server.local_addr();

    let health = health_check(
        &addr.to_string(),
        TOKEN,
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(health.protocol_version, axion_dr_agent::PROTOCOL_VERSION);
    assert!(health.read_only);
    assert_eq!(health.agent_version, env!("CARGO_PKG_VERSION"));

    let standby = plain_standby(addr, &standby_repo, &state);
    let report = standby.sync_once().unwrap();
    assert_eq!(report.manifests_seen, 2);
    assert_eq!(report.manifests_transferred, 2);
    assert_eq!(report.last_backup_id, 2);
    assert_eq!(report.latest_verified, Some(2));
    assert!(report.blobs_fetched >= 2);
    assert!(report.bytes_fetched > 0);
    assert!(state.exists());

    let backups = list_backups(&mut OsEnv::new(standby_repo.clone()).unwrap(), "", None).unwrap();
    assert_eq!(
        backups.iter().map(|m| m.backup_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
    verify_backup(
        &mut OsEnv::new(standby_repo.clone()).unwrap(),
        "",
        Some(2),
        None,
    )
    .unwrap();

    // Idempotent second poll fetches nothing new.
    let second = standby.sync_once().unwrap();
    assert_eq!(second.manifests_transferred, 0);
    assert_eq!(second.blobs_fetched, 0);
    assert_eq!(second.latest_verified, Some(2));

    let promoted = promote(&PromoteConfig {
        repo_dir: standby_repo.clone(),
        data_dir: promote_dir.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap();
    assert_eq!(promoted.restore.backup_id, 2);
    assert!(promoted.tables.contains(&"items".to_string()));
    assert_eq!(query_ids(&promote_dir), vec![1, 2, 3]);

    // Promotion refuses a non-empty target.
    let err = promote(&PromoteConfig {
        repo_dir: standby_repo.clone(),
        data_dir: promote_dir.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap_err();
    assert!(matches!(err, AgentError::Conflict(_)), "{err}");
    assert_eq!(query_ids(&promote_dir), vec![1, 2, 3]);

    // Selected older backup can be promoted into a new empty directory.
    let older_dir = tmp.join("promote-older");
    let older = promote(&PromoteConfig {
        repo_dir: standby_repo.clone(),
        data_dir: older_dir.clone(),
        prefix: "axion".to_string(),
        backup_id: Some(1),
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap();
    assert_eq!(older.restore.backup_id, 1);
    assert_eq!(query_ids(&older_dir), vec![1, 2]);
    server.shutdown();
}

#[test]
fn invalid_token_rejected() {
    let tmp = TempDir::new("auth");
    let repo = tmp.join("repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let server = start_primary(&repo);
    let addr = server.local_addr();

    let mut config = StandbyConfig::new(addr.to_string(), "wrong-token", &standby_repo, &state);
    config.connect_timeout = Duration::from_secs(2);
    config.io_timeout = Duration::from_secs(2);
    let err = Standby::new(config).sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Auth(_)), "{err}");
    assert!(err.to_string().contains("invalid token"), "{err}");
    assert!(repo_files(&standby_repo.join("manifests")).is_empty());

    let err = health_check(
        &addr.to_string(),
        "wrong-token",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap_err();
    assert!(matches!(err, AgentError::Auth(_)), "{err}");
    server.shutdown();
}

#[test]
fn corrupted_and_truncated_blob_rejected() {
    let tmp = TempDir::new("corrupt");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);
    let (blob_name, original) = referenced_blob(&primary_repo, 1);
    let primary_blob = primary_repo.join("blobs").join(&blob_name);
    let server = start_primary(&primary_repo);
    let addr = server.local_addr();
    let standby = plain_standby(addr, &standby_repo, &state);

    // Same-size byte corruption.
    let mut corrupt = original.clone();
    let mid = corrupt.len() / 2;
    corrupt[mid] ^= 0x5a;
    fs::write(&primary_blob, &corrupt).unwrap();
    let err = standby.sync_once().unwrap_err();
    assert!(
        err.to_string().contains("rejected") || err.to_string().contains("mismatch"),
        "{err}"
    );
    assert!(repo_files(&standby_repo.join("manifests")).is_empty());
    assert!(!standby_repo.join("blobs").join(&blob_name).exists());
    assert!(!repo_files(&standby_repo.join("blobs"))
        .keys()
        .any(|name| name.ends_with(".tmp")));

    // Restore the primary blob, then truncation on a fresh standby must also fail.
    fs::write(&primary_blob, &original).unwrap();
    let truncated_repo = tmp.join("standby-truncated");
    let truncated_state = tmp.join("standby-truncated.state");
    fs::write(&primary_blob, &original[..original.len() - 1]).unwrap();
    let standby2 = plain_standby(addr, &truncated_repo, &truncated_state);
    let err = standby2.sync_once().unwrap_err();
    assert!(
        err.to_string().contains("rejected") || err.to_string().contains("mismatch"),
        "{err}"
    );
    assert!(repo_files(&truncated_repo.join("manifests")).is_empty());
    assert!(!truncated_repo.join("blobs").join(&blob_name).exists());
    assert!(!repo_files(&truncated_repo.join("blobs"))
        .keys()
        .any(|name| name.ends_with(".tmp")));

    // Restored source works and fully replicates.
    fs::write(&primary_blob, &original).unwrap();
    let report = standby.sync_once().unwrap();
    assert_eq!(report.latest_verified, Some(1));
    verify_local_repo(&standby_repo, &BackupKeys::default(), None).unwrap();
    server.shutdown();
}

#[test]
fn tampered_manifest_rejected() {
    let tmp = TempDir::new("tamper-manifest");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);

    let path = manifest_path(&primary_repo, 1);
    let mut bytes = fs::read(&path).unwrap();
    bytes[12] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let server = start_primary(&primary_repo);
    let standby = plain_standby(server.local_addr(), &standby_repo, &state);
    let err = standby.sync_once().unwrap_err();
    assert!(
        err.to_string().contains("manifest") && err.to_string().contains("rejected"),
        "{err}"
    );
    assert!(repo_files(&standby_repo.join("manifests")).is_empty());
    assert!(!manifest_path(&standby_repo, 1).exists());
    server.shutdown();
}

#[test]
fn conflict_refuses_overwriting_valid_local_manifest() {
    let tmp = TempDir::new("conflict");
    let repo_a = tmp.join("repo-a");
    let repo_b = tmp.join("repo-b");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env_a, mut engine_a) = init_source(&tmp.join("data-a"));
    make_backup(&mut env_a, &mut engine_a, &repo_a, BackupOptions::default());
    drop(engine_a);

    let server_a = start_primary(&repo_a);
    let standby = plain_standby(server_a.local_addr(), &standby_repo, &state);
    standby.sync_once().unwrap();
    let local_before = fs::read(manifest_path(&standby_repo, 1)).unwrap();
    server_a.shutdown();

    let (mut env_b, mut engine_b) = init_source(&tmp.join("data-b"));
    insert_item(&mut engine_b, 99, "different");
    make_backup(&mut env_b, &mut engine_b, &repo_b, BackupOptions::default());
    drop(engine_b);
    let server_b = start_primary(&repo_b);
    let standby_b = plain_standby(server_b.local_addr(), &standby_repo, &state);
    let err = standby_b.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Conflict(_)), "{err}");
    assert_eq!(
        fs::read(manifest_path(&standby_repo, 1)).unwrap(),
        local_before
    );
    verify_local_repo(&standby_repo, &BackupKeys::default(), Some(1)).unwrap();
    server_b.shutdown();
}

#[test]
fn local_corrupt_blob_repaired_and_valid_local_blob_preserved() {
    let tmp = TempDir::new("repair");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);

    let server = start_primary(&primary_repo);
    let standby = plain_standby(server.local_addr(), &standby_repo, &state);
    standby.sync_once().unwrap();

    let (blob_name, original) = referenced_blob(&primary_repo, 1);
    let standby_blob = standby_repo.join("blobs").join(&blob_name);
    assert_eq!(fs::read(&standby_blob).unwrap(), original);

    // Corrupt the local standby blob; poll repairs it from the primary.
    let mut bad = original.clone();
    bad[0] ^= 0x11;
    fs::write(&standby_blob, &bad).unwrap();
    let report = standby.sync_once().unwrap();
    assert!(report.blobs_fetched >= 1);
    assert_eq!(fs::read(&standby_blob).unwrap(), original);
    verify_local_repo(&standby_repo, &BackupKeys::default(), None).unwrap();

    // Corrupt the primary copy while the local object is valid: the valid local
    // object must not be overwritten and the poll must still succeed.
    let primary_blob = primary_repo.join("blobs").join(&blob_name);
    fs::write(&primary_blob, &bad).unwrap();
    let report = standby.sync_once().unwrap();
    assert_eq!(report.blobs_fetched, 0);
    assert_eq!(fs::read(&standby_blob).unwrap(), original);
    verify_local_repo(&standby_repo, &BackupKeys::default(), None).unwrap();
    server.shutdown();
}

#[test]
fn resume_after_interrupted_transfer_skips_completed_blobs() {
    let tmp = TempDir::new("resume");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env, mut engine) = init_source(&data);
    engine.checkpoint(&mut env).unwrap();
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);

    let raw_manifest = fs::read(manifest_path(&primary_repo, 1)).unwrap();
    let manifest = decode_manifest_bytes(&raw_manifest).unwrap();
    assert!(manifest.files.len() >= 2);
    let first_blob = manifest.files[0].blob.clone();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_addr = listener.local_addr().unwrap();
    let repo_clone = primary_repo.clone();
    let fake = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let (msg, _) = read_frame_raw(&mut stream).unwrap();
        assert_eq!(msg, 0x01);
        let mut hello = Vec::new();
        hello.extend_from_slice(&1u16.to_be_bytes());
        hello.extend_from_slice(&(64u32 * 1024).to_be_bytes());
        hello.extend_from_slice(&(64u64 * 1024 * 1024).to_be_bytes());
        write_frame_raw(&mut stream, 0x81, &hello).unwrap();
        let mut blob_requests = 0usize;
        loop {
            let (msg, payload) = match read_frame_raw(&mut stream) {
                Ok(frame) => frame,
                Err(_) => return,
            };
            match msg {
                0x03 => {
                    let mut out = Vec::new();
                    out.extend_from_slice(&1u32.to_be_bytes());
                    out.extend_from_slice(&1u64.to_be_bytes());
                    out.extend_from_slice(&(raw_manifest.len() as u64).to_be_bytes());
                    out.extend_from_slice(&crc32c(&raw_manifest).to_be_bytes());
                    write_frame_raw(&mut stream, 0x83, &out).unwrap();
                }
                0x04 => {
                    let mut out = Vec::new();
                    out.extend_from_slice(&(raw_manifest.len() as u64).to_be_bytes());
                    out.extend_from_slice(&crc32c(&raw_manifest).to_be_bytes());
                    write_frame_raw(&mut stream, 0x84, &out).unwrap();
                    for chunk in raw_manifest.chunks(64 * 1024) {
                        write_frame_raw(&mut stream, 0x06, chunk).unwrap();
                    }
                    write_frame_raw(&mut stream, 0x07, &[]).unwrap();
                }
                0x05 => {
                    let len = u32::from_be_bytes(payload[0..4].try_into().unwrap()) as usize;
                    let name = String::from_utf8(payload[4..4 + len].to_vec()).unwrap();
                    let bytes = fs::read(repo_clone.join("blobs").join(&name)).unwrap();
                    let mut start = Vec::new();
                    start.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
                    start.extend_from_slice(&crc32c(&bytes).to_be_bytes());
                    write_frame_raw(&mut stream, 0x85, &start).unwrap();
                    blob_requests += 1;
                    if blob_requests == 1 {
                        for chunk in bytes.chunks(64 * 1024) {
                            write_frame_raw(&mut stream, 0x06, chunk).unwrap();
                        }
                        write_frame_raw(&mut stream, 0x07, &[]).unwrap();
                    } else {
                        // First blob completed; drop mid-transfer for the second blob.
                        let partial = &bytes[..(bytes.len() / 2).max(1).min(bytes.len())];
                        write_frame_raw(&mut stream, 0x06, partial).unwrap();
                        return;
                    }
                }
                _ => return,
            }
        }
    });

    let mut config = StandbyConfig::new(fake_addr.to_string(), TOKEN, &standby_repo, &state);
    config.connect_timeout = Duration::from_secs(2);
    config.io_timeout = Duration::from_secs(2);
    let standby = Standby::new(config);
    let err = standby.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Io(_)), "{err}");
    fake.join().unwrap();
    assert!(!manifest_path(&standby_repo, 1).exists());
    assert!(standby_repo.join("blobs").join(&first_blob).exists());
    assert!(!repo_files(&standby_repo.join("blobs"))
        .keys()
        .any(|name| name.ends_with(".tmp")));

    // Restart against the real primary: completed blob is skipped and sync completes.
    let server = start_primary(&primary_repo);
    let resumed = plain_standby(server.local_addr(), &standby_repo, &state);
    let report = resumed.sync_once().unwrap();
    assert!(report.resumed_pending, "{report:?}");
    assert_eq!(report.manifests_transferred, 1);
    assert_eq!(report.blobs_fetched, manifest.files.len() - 1);
    assert!(report.blobs_skipped_valid >= 1);
    assert_eq!(report.latest_verified, Some(1));
    verify_local_repo(&standby_repo, &BackupKeys::default(), Some(1)).unwrap();
    let promoted = tmp.join("promoted");
    promote(&PromoteConfig {
        repo_dir: standby_repo,
        data_dir: promoted.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap();
    assert_eq!(query_ids(&promoted), vec![1, 2]);
    server.shutdown();
}

#[test]
fn concurrent_backups_while_standby_pulls() {
    let tmp = TempDir::new("concurrent");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");

    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);
    drop(env);

    let server = start_primary(&primary_repo);
    let standby = plain_standby(server.local_addr(), &standby_repo, &state);

    let data_clone = data.clone();
    let repo_clone = primary_repo.clone();
    let done = Arc::new(AtomicBool::new(false));
    let done_thread = Arc::clone(&done);
    let writer = thread::spawn(move || {
        let mut env = OsEnv::new(data_clone).unwrap();
        let mut engine = TableEngine::open(&mut env, "axion").unwrap();
        for id in 3..=6 {
            insert_item(&mut engine, id, &format!("row-{id}"));
            let mut repo_env = OsEnv::new(repo_clone.clone()).unwrap();
            backup_table_engine(
                &mut env,
                &mut engine,
                &mut repo_env,
                "",
                &BackupOptions {
                    incremental: true,
                    ..BackupOptions::default()
                },
            )
            .unwrap();
            thread::sleep(Duration::from_millis(10));
        }
        done_thread.store(true, Ordering::SeqCst);
    });

    let mut loops = 0usize;
    loop {
        let report = standby.sync_once().unwrap();
        loops += 1;
        if done.load(Ordering::SeqCst) && report.last_backup_id == 5 {
            break;
        }
        assert!(loops < 2000, "standby did not converge");
        thread::sleep(Duration::from_millis(2));
    }
    writer.join().unwrap();
    let final_report = standby.sync_once().unwrap();
    assert_eq!(final_report.latest_verified, Some(5));
    let backups = list_backups(&mut OsEnv::new(standby_repo.clone()).unwrap(), "", None).unwrap();
    assert_eq!(
        backups.iter().map(|m| m.backup_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    verify_backup(
        &mut OsEnv::new(standby_repo.clone()).unwrap(),
        "",
        Some(5),
        None,
    )
    .unwrap();
    let promoted = tmp.join("promoted");
    promote(&PromoteConfig {
        repo_dir: standby_repo,
        data_dir: promoted.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap();
    assert_eq!(query_ids(&promoted), vec![1, 2, 3, 4, 5, 6]);
    server.shutdown();
}

#[test]
fn encrypted_repository_with_key_file_replication_and_promotion() {
    let tmp = TempDir::new("encrypted");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let key_path = tmp.join("backup.key");
    let key_hex = "42".repeat(32);
    fs::write(&key_path, format!("active=b1\nb1={key_hex}\n")).unwrap();

    let provider = Arc::new(FileKeyProvider::from_path(key_path.to_string_lossy()).unwrap());
    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions {
            incremental: false,
            key: None,
            key_provider: Some(provider),
        },
    );
    drop(engine);

    let server = start_primary(&primary_repo);
    let addr = server.local_addr();

    // Without a key, encrypted manifests cannot be validated/committed.
    let no_key_state = tmp.join("no-key.state");
    let no_key_repo = tmp.join("no-key-repo");
    let no_key = plain_standby(addr, &no_key_repo, &no_key_state);
    let err = no_key.sync_once().unwrap_err();
    assert!(err.to_string().contains("key"), "{err}");
    assert!(repo_files(&no_key_repo.join("manifests")).is_empty());

    let keys = BackupKeys::from_sources(None, Some(&key_path), None).unwrap();
    let mut config = StandbyConfig::new(addr.to_string(), TOKEN, &standby_repo, &state);
    config.keys = keys.clone();
    config.connect_timeout = Duration::from_secs(2);
    config.io_timeout = Duration::from_secs(5);
    let standby = Standby::new(config);
    let report = standby.sync_once().unwrap();
    assert_eq!(report.latest_verified, Some(1));
    verify_local_repo(&standby_repo, &keys, None).unwrap();

    let promoted = tmp.join("promoted");
    promote(&PromoteConfig {
        repo_dir: standby_repo,
        data_dir: promoted.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys,
        data_key: None,
    })
    .unwrap();
    assert_eq!(query_ids(&promoted), vec![1, 2]);
    server.shutdown();
}

#[test]
fn cli_help_lists_commands() {
    let output = Command::new(env!("CARGO_BIN_EXE_axion-dr-agent"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("primary"));
    assert!(text.contains("standby"));
    assert!(text.contains("promote"));
    assert!(text.contains("--once"));
}

fn read_frame_raw(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    let msg = payload.remove(0);
    Ok((msg, payload))
}

fn write_frame_raw(stream: &mut TcpStream, msg: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = (payload.len() + 1) as u32;
    stream.write_all(&len.to_be_bytes())?;
    stream.write_all(&[msg])?;
    stream.write_all(payload)?;
    Ok(())
}

#[test]
fn promote_with_data_key_restores_usable_encrypted_data_dir() {
    let tmp = TempDir::new("data-key");
    let data = tmp.join("data");
    let primary_repo = tmp.join("primary-repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let promoted = tmp.join("promoted");
    let (mut env, mut engine) = init_source(&data);
    make_backup(
        &mut env,
        &mut engine,
        &primary_repo,
        BackupOptions::default(),
    );
    drop(engine);
    let server = start_primary(&primary_repo);
    let standby = plain_standby(server.local_addr(), &standby_repo, &state);
    standby.sync_once().unwrap();
    server.shutdown();

    let data_key = [7u8; 32];
    promote(&PromoteConfig {
        repo_dir: standby_repo,
        data_dir: promoted.clone(),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: Some(data_key),
    })
    .unwrap();

    let raw_env = OsEnv::new(promoted.clone()).unwrap();
    let mut enc_env = EncryptedEnv::new(raw_env, data_key);
    let mut engine = TableEngine::open(&mut enc_env, "axion").unwrap();
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    let ids: Vec<i64> = match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(v) => v,
                other => panic!("unexpected value {other:?}"),
            })
            .collect(),
        other => panic!("unexpected result {other:?}"),
    };
    assert_eq!(ids, vec![1, 2]);
    drop(engine);
    // Plaintext open must fail for an encrypted data directory.
    let mut plain_env = OsEnv::new(promoted).unwrap();
    assert!(TableEngine::open(&mut plain_env, "axion").is_err());
}
