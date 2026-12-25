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
    health_check, promote, read_fence, token_from_env, token_from_file, verify_local_repo,
    write_fence, AgentError, BackupKeys, FenceRecord, LeaseLock, PrimaryConfig, PrimaryServer,
    PrimaryTlsConfig, PromoteConfig, Standby, StandbyConfig, StandbyRun, StandbyTlsConfig,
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
    assert_eq!(health.epoch, 1);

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
        hello.extend_from_slice(&2u16.to_be_bytes());
        hello.extend_from_slice(&(64u32 * 1024).to_be_bytes());
        hello.extend_from_slice(&(64u64 * 1024 * 1024).to_be_bytes());
        hello.extend_from_slice(&1u64.to_be_bytes());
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
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    }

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
            algorithm: None,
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

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn private_fixture(name: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let dir = std::env::temp_dir().join(format!(
        "axion_dr_fixture_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).unwrap();
    let dst = dir.join(name);
    fs::copy(fixture(name), &dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o600)).unwrap();
    }
    dst
}

fn tls_primary(repo: &Path, cert: &str, key: &str, client_ca: Option<&str>) -> PrimaryConfig {
    let mut config = PrimaryConfig::new(repo, "127.0.0.1:0", TOKEN);
    config.io_timeout = Duration::from_secs(5);
    config.tls = Some(PrimaryTlsConfig {
        cert_file: fixture(cert),
        key_file: private_fixture(key),
        client_ca_file: client_ca.map(fixture),
    });
    config
}

fn tls_standby_config(
    addr: SocketAddr,
    repo: &Path,
    state: &Path,
    ca: Option<&str>,
    server_name: Option<&str>,
    identity: Option<(&str, &str)>,
    insecure: bool,
) -> StandbyConfig {
    let mut config = StandbyConfig::new(addr.to_string(), TOKEN, repo, state);
    config.connect_timeout = Duration::from_secs(2);
    config.io_timeout = Duration::from_secs(5);
    config.interval = Duration::from_millis(50);
    config.backoff_base = Duration::from_millis(10);
    config.backoff_max = Duration::from_millis(50);
    config.tls = Some(StandbyTlsConfig {
        ca_file: ca.map(fixture),
        server_name: server_name.map(str::to_string),
        client_cert_file: identity.map(|(c, _)| fixture(c)),
        client_key_file: identity.map(|(_, k)| private_fixture(k)),
        insecure,
    });
    config
}

fn backup_one(tmp: &TempDir, data_name: &str, repo_name: &str) -> PathBuf {
    let data = tmp.join(data_name);
    let repo = tmp.join(repo_name);
    let (mut env, mut engine) = init_source(&data);
    make_backup(&mut env, &mut engine, &repo, BackupOptions::default());
    drop(engine);
    repo
}

#[test]
fn tls_server_auth_rejects_plaintext_wrong_ca_and_wrong_hostname() {
    let tmp = TempDir::new("tls-auth");
    let repo = backup_one(&tmp, "data", "repo");
    let server = PrimaryServer::start(tls_primary(
        &repo,
        "server_cert.pem",
        "server_key.pem",
        None,
    ))
    .unwrap();
    let addr = server.local_addr();

    // Plaintext client fails closed against a TLS primary.
    let plain_repo = tmp.join("plain-standby");
    let plain_state = tmp.join("plain.state");
    let plain = plain_standby(addr, &plain_repo, &plain_state);
    assert!(plain.sync_once().is_err());
    assert!(repo_files(&plain_repo.join("manifests")).is_empty());

    // Wrong CA fails certificate verification.
    let wrong_ca_repo = tmp.join("wrong-ca-standby");
    let wrong_ca_state = tmp.join("wrong-ca.state");
    let wrong_ca = Standby::new(tls_standby_config(
        addr,
        &wrong_ca_repo,
        &wrong_ca_state,
        Some("wrong_ca_cert.pem"),
        Some("localhost"),
        None,
        false,
    ));
    let err = wrong_ca.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Auth(_)), "{err}");
    assert!(repo_files(&wrong_ca_repo.join("manifests")).is_empty());

    // Correct CA but wrong server name fails hostname verification.
    let wrong_name_repo = tmp.join("wrong-name-standby");
    let wrong_name_state = tmp.join("wrong-name.state");
    let wrong_name = Standby::new(tls_standby_config(
        addr,
        &wrong_name_repo,
        &wrong_name_state,
        Some("ca_cert.pem"),
        Some("wrong.example.com"),
        None,
        false,
    ));
    let err = wrong_name.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Auth(_)), "{err}");
    assert!(repo_files(&wrong_name_repo.join("manifests")).is_empty());

    // Missing CA without the explicit insecure test hook fails closed before trusting.
    let no_ca_repo = tmp.join("no-ca-standby");
    let no_ca_state = tmp.join("no-ca.state");
    let no_ca = Standby::new(tls_standby_config(
        addr,
        &no_ca_repo,
        &no_ca_state,
        None,
        None,
        None,
        false,
    ));
    let err = no_ca.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::InvalidArgument(_)), "{err}");
    assert!(repo_files(&no_ca_repo.join("manifests")).is_empty());

    // Valid CA + hostname succeeds, both default IP SAN and explicit localhost SNI.
    let ok_repo = tmp.join("ok-standby");
    let ok_state = tmp.join("ok.state");
    let ok = Standby::new(tls_standby_config(
        addr,
        &ok_repo,
        &ok_state,
        Some("ca_cert.pem"),
        Some("localhost"),
        None,
        false,
    ));
    let report = ok.sync_once().unwrap();
    assert_eq!(report.latest_verified, Some(1));
    verify_local_repo(&ok_repo, &BackupKeys::default(), Some(1)).unwrap();

    // Explicit --tls-insecure test hook accepts even an untrusted CA/hostname.
    let insecure_repo = tmp.join("insecure-standby");
    let insecure_state = tmp.join("insecure.state");
    let insecure = Standby::new(tls_standby_config(
        addr,
        &insecure_repo,
        &insecure_state,
        Some("wrong_ca_cert.pem"),
        Some("wrong.example.com"),
        None,
        true,
    ));
    assert_eq!(insecure.sync_once().unwrap().latest_verified, Some(1));
    server.shutdown();
}

#[test]
fn mtls_requires_trusted_client_certificate() {
    let tmp = TempDir::new("mtls");
    let repo = backup_one(&tmp, "data", "repo");
    let server = PrimaryServer::start(tls_primary(
        &repo,
        "server_cert.pem",
        "server_key.pem",
        Some("ca_cert.pem"),
    ))
    .unwrap();
    let addr = server.local_addr();

    // No client certificate: handshake rejected.
    let no_cert_repo = tmp.join("no-cert-standby");
    let no_cert_state = tmp.join("no-cert.state");
    let no_cert = Standby::new(tls_standby_config(
        addr,
        &no_cert_repo,
        &no_cert_state,
        Some("ca_cert.pem"),
        Some("localhost"),
        None,
        false,
    ));
    let err = no_cert.sync_once().unwrap_err();
    assert!(
        matches!(err, AgentError::Auth(_)) || err.to_string().contains("CertificateRequired"),
        "{err}"
    );
    assert!(repo_files(&no_cert_repo.join("manifests")).is_empty());

    // Client certificate signed by an untrusted CA: rejected.
    let wrong_ca_server = PrimaryServer::start(tls_primary(
        &repo,
        "server_cert.pem",
        "server_key.pem",
        Some("wrong_ca_cert.pem"),
    ))
    .unwrap();
    let wrong_identity_repo = tmp.join("wrong-id-standby");
    let wrong_identity_state = tmp.join("wrong-id.state");
    let wrong_identity = Standby::new(tls_standby_config(
        wrong_ca_server.local_addr(),
        &wrong_identity_repo,
        &wrong_identity_state,
        Some("ca_cert.pem"),
        Some("localhost"),
        Some(("client_cert.pem", "client_key.pem")),
        false,
    ));
    assert!(wrong_identity.sync_once().is_err());
    assert!(repo_files(&wrong_identity_repo.join("manifests")).is_empty());
    wrong_ca_server.shutdown();

    // Matching client cert/key succeeds; missing key is rejected before use.
    let ok_repo = tmp.join("mtls-ok-standby");
    let ok_state = tmp.join("mtls-ok.state");
    let ok = Standby::new(tls_standby_config(
        addr,
        &ok_repo,
        &ok_state,
        Some("ca_cert.pem"),
        Some("localhost"),
        Some(("client_cert.pem", "client_key.pem")),
        false,
    ));
    assert_eq!(ok.sync_once().unwrap().latest_verified, Some(1));

    let mut missing_config = tls_standby_config(
        addr,
        &tmp.join("missing-key-standby"),
        &tmp.join("missing-key.state"),
        Some("ca_cert.pem"),
        Some("localhost"),
        None,
        false,
    );
    missing_config.tls = Some(StandbyTlsConfig {
        ca_file: Some(fixture("ca_cert.pem")),
        server_name: Some("localhost".to_string()),
        client_cert_file: Some(fixture("client_cert.pem")),
        client_key_file: None,
        insecure: false,
    });
    let missing_key = Standby::new(missing_config);
    assert!(matches!(
        missing_key.sync_once().unwrap_err(),
        AgentError::InvalidArgument(_)
    ));
    server.shutdown();
}

#[test]
fn invalid_server_tls_files_fail_closed() {
    let tmp = TempDir::new("tls-bad-config");
    let repo = backup_one(&tmp, "data", "repo");
    let bad = tmp.join("bad.pem");
    fs::write(&bad, b"not a pem").unwrap();
    let mut config = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
    config.tls = Some(PrimaryTlsConfig {
        cert_file: bad.clone(),
        key_file: private_fixture("server_key.pem"),
        client_ca_file: None,
    });
    assert!(PrimaryServer::start(config).is_err());
    let mut config = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
    config.tls = Some(PrimaryTlsConfig {
        cert_file: fixture("server_cert.pem"),
        key_file: bad,
        client_ca_file: None,
    });
    assert!(PrimaryServer::start(config).is_err());
}

#[test]
fn token_file_permissions_and_env_sources() {
    let tmp = TempDir::new("tokens");
    let token_file = tmp.join("dr.token");
    fs::write(&token_file, "file-secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&token_file, fs::Permissions::from_mode(0o644)).unwrap();
        let err = token_from_file(&token_file).unwrap_err();
        assert!(err.to_string().contains("insecure mode"), "{err}");
        assert!(!err.to_string().contains("file-secret"));
        fs::set_permissions(&token_file, fs::Permissions::from_mode(0o640)).unwrap();
        assert!(matches!(
            token_from_file(&token_file),
            Err(AgentError::InvalidArgument(_))
        ));
        fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert_eq!(token_from_file(&token_file).unwrap(), "file-secret");

    let dir = tmp.join("dir-token");
    fs::create_dir_all(&dir).unwrap();
    assert!(token_from_file(&dir).is_err());
    assert!(token_from_file(&tmp.join("missing.token")).is_err());

    let var = format!("AXION_DR_TEST_TOKEN_{}", std::process::id());
    std::env::set_var(&var, "env-secret\r\n");
    assert_eq!(token_from_env(&var).unwrap(), "env-secret");
    std::env::remove_var(&var);
    let err = token_from_env(&var).unwrap_err();
    assert!(err.to_string().contains(&var), "{err}");
    std::env::set_var(&var, "\n");
    assert!(token_from_env(&var).is_err());
    std::env::remove_var(&var);

    let standby_cfg = StandbyConfig::new("127.0.0.1:1", TOKEN, tmp.join("r"), tmp.join("s"));
    let debug = format!("{standby_cfg:?}");
    assert!(!debug.contains(TOKEN), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    let primary_cfg = PrimaryConfig::new(tmp.join("r"), "127.0.0.1:0", TOKEN);
    let debug = format!("{primary_cfg:?}");
    assert!(!debug.contains(TOKEN), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[test]
fn cli_token_sources_reject_conflicts_and_insecure_files() {
    let tmp = TempDir::new("cli-token");
    let repo = tmp.join("repo");
    fs::create_dir_all(&repo).unwrap();
    let bad = tmp.join("bad.token");
    fs::write(&bad, "cli-secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bad, fs::Permissions::from_mode(0o644)).unwrap();
    }
    let output = Command::new(env!("CARGO_BIN_EXE_axion-dr-agent"))
        .args([
            "primary",
            "--repo",
            repo.to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--token-file",
            bad.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("insecure mode"), "{stderr}");
    assert!(!stderr.contains("cli-secret"), "{stderr}");

    let output = Command::new(env!("CARGO_BIN_EXE_axion-dr-agent"))
        .args([
            "primary",
            "--repo",
            repo.to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--token",
            "one",
            "--token-file",
            bad.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("specify only one"), "{stderr}");

    let output = Command::new(env!("CARGO_BIN_EXE_axion-dr-agent"))
        .args([
            "standby",
            "--primary",
            "127.0.0.1:1",
            "--repo",
            repo.to_str().unwrap(),
            "--state",
            tmp.join("state").to_str().unwrap(),
            "--token-env",
            "AXION_DR_TEST_UNSET_VAR",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not set"), "{stderr}");
}

#[test]
fn primary_lease_excludes_second_primary_and_releases_on_shutdown() {
    let tmp = TempDir::new("primary-lease");
    let repo = backup_one(&tmp, "data", "repo");
    let lease = tmp.join("dr.lease");
    let mut config = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
    config.lease_file = Some(lease.clone());
    let server = PrimaryServer::start(config).unwrap();
    let mut config2 = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
    config2.lease_file = Some(lease.clone());
    let err = match PrimaryServer::start(config2) {
        Ok(_) => panic!("second primary acquired held lease"),
        Err(err) => err,
    };
    assert!(matches!(err, AgentError::Conflict(_)), "{err}");
    server.shutdown();
    let mut config3 = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
    config3.lease_file = Some(lease);
    let server3 = PrimaryServer::start(config3).unwrap();
    server3.shutdown();
}

#[test]
fn auto_promote_requires_failures_free_lease_and_holds_it() {
    let tmp = TempDir::new("auto-promote");
    let repo = backup_one(&tmp, "data", "repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let lease = tmp.join("dr.lease");

    // Authentication/configuration failures on a reachable primary must never auto-promote.
    let auth_server = start_primary(&repo);
    let auth_lease = tmp.join("auth.lease");
    let mut auth_cfg = StandbyConfig::new(
        auth_server.local_addr().to_string(),
        "wrong-token",
        tmp.join("auth-standby"),
        tmp.join("auth.state"),
    );
    auth_cfg.connect_timeout = Duration::from_secs(2);
    auth_cfg.io_timeout = Duration::from_secs(2);
    auth_cfg.auto_promote = true;
    auth_cfg.auto_promote_after_failures = 1;
    auth_cfg.lease_file = Some(auth_lease.clone());
    let auth_standby = Standby::new(auth_cfg);
    let err = auth_standby.run_once_auto().unwrap_err();
    assert!(matches!(err, AgentError::Auth(_)), "{err}");
    assert!(read_fence(&axion_dr_agent::default_fence_path(
        &tmp.join("auth-standby")
    ))
    .unwrap()
    .is_none());
    assert!(LeaseLock::acquire(&auth_lease).is_ok());
    auth_server.shutdown();
    // Grab a port with no listener.
    let dead_addr = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let mut config = StandbyConfig::new(dead_addr.to_string(), TOKEN, &standby_repo, &state);
    config.connect_timeout = Duration::from_millis(200);
    config.io_timeout = Duration::from_millis(200);
    config.interval = Duration::from_millis(10);
    config.backoff_base = Duration::from_millis(10);
    config.backoff_max = Duration::from_millis(20);
    config.auto_promote = true;
    config.auto_promote_after_failures = 2;
    config.lease_file = Some(lease.clone());
    let standby = Standby::new(config);

    // Below threshold: failure only, no promotion.
    assert!(standby.run_once_auto().is_err());
    assert!(
        read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
            .unwrap()
            .map(|rec| rec.promoted)
            .unwrap_or(false)
            == false
    );

    // Threshold reached but lease held by another process: still no promotion.
    let held = LeaseLock::acquire(&lease).unwrap();
    let err = standby.run_once_auto().unwrap_err();
    assert!(err.to_string().contains("lease file"), "{err}");
    assert!(
        !read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
            .unwrap()
            .map(|rec| rec.promoted)
            .unwrap_or(false)
    );
    drop(held);

    // Lease free: promote, increment epoch past default primary epoch 1, hold lease.
    match standby.run_once_auto().unwrap() {
        StandbyRun::AutoPromoted { epoch } => assert_eq!(epoch, 2),
        other => panic!("expected auto-promotion, got {other:?}"),
    }
    let rec = read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
        .unwrap()
        .unwrap();
    assert_eq!(
        rec,
        FenceRecord {
            epoch: 2,
            promoted: true
        }
    );
    assert!(matches!(
        LeaseLock::acquire(&lease),
        Err(AgentError::Conflict(_))
    ));
    // Repeated auto attempts do not increment the epoch again while promoted.
    assert!(standby.run_once_auto().is_err());
    assert_eq!(
        read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
            .unwrap()
            .unwrap()
            .epoch,
        2
    );
    drop(standby);
    assert!(LeaseLock::acquire(&lease).is_ok());
    let _ = repo;
}

#[test]
fn auto_promote_requires_lease_file_configuration() {
    let tmp = TempDir::new("auto-promote-no-lease");
    let mut config = StandbyConfig::new(
        "127.0.0.1:1",
        TOKEN,
        tmp.join("standby-repo"),
        tmp.join("state"),
    );
    config.auto_promote = true;
    config.auto_promote_after_failures = 1;
    let err = Standby::new(config).sync_once().unwrap_err();
    assert!(matches!(err, AgentError::InvalidArgument(_)), "{err}");
    let mut config = StandbyConfig::new(
        "127.0.0.1:1",
        TOKEN,
        tmp.join("standby-repo2"),
        tmp.join("state2"),
    );
    config.auto_promote = true;
    config.auto_promote_after_failures = 0;
    config.lease_file = Some(tmp.join("lease"));
    let err = Standby::new(config).sync_once().unwrap_err();
    assert!(matches!(err, AgentError::InvalidArgument(_)), "{err}");
}

#[test]
fn promotion_increments_epoch_and_fences_old_primary_protocol() {
    let tmp = TempDir::new("fence-old");
    let repo = backup_one(&tmp, "data", "repo");
    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    let server = start_primary(&repo);
    assert_eq!(server.epoch(), 1);
    let addr = server.local_addr();
    let standby = plain_standby(addr, &standby_repo, &state);
    assert_eq!(standby.sync_once().unwrap().latest_verified, Some(1));
    assert_eq!(
        read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
            .unwrap()
            .unwrap(),
        FenceRecord {
            epoch: 1,
            promoted: false
        }
    );
    server.shutdown();

    let promoted = promote(&PromoteConfig {
        repo_dir: standby_repo.clone(),
        data_dir: tmp.join("promoted"),
        prefix: "axion".to_string(),
        backup_id: None,
        keys: BackupKeys::default(),
        data_key: None,
    })
    .unwrap();
    assert_eq!(promoted.epoch, 2);
    assert_eq!(
        read_fence(&axion_dr_agent::default_fence_path(&standby_repo))
            .unwrap()
            .unwrap(),
        FenceRecord {
            epoch: 2,
            promoted: true
        }
    );

    // Old primary restarts at epoch 1, then a promoted standby contacts it with epoch 2.
    let old_primary = start_primary(&repo);
    let old_addr = old_primary.local_addr();
    assert_eq!(old_primary.epoch(), 1);
    let promoted_standby = plain_standby(old_addr, &standby_repo, &state);
    let err = promoted_standby.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Fenced(_)), "{err}");
    assert_eq!(
        read_fence(&axion_dr_agent::default_fence_path(&repo))
            .unwrap()
            .unwrap(),
        FenceRecord {
            epoch: 2,
            promoted: true
        }
    );

    // Old primary now rejects all clients, including health checks.
    let err = health_check(
        &old_addr.to_string(),
        TOKEN,
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap_err();
    assert!(matches!(err, AgentError::Fenced(_)), "{err}");

    // And a restarted primary on the fenced repo refuses to start/serve.
    let err = match PrimaryServer::start({
        let mut c = PrimaryConfig::new(&repo, "127.0.0.1:0", TOKEN);
        c.io_timeout = Duration::from_secs(5);
        c
    }) {
        Ok(_) => panic!("fenced primary started"),
        Err(err) => err,
    };
    assert!(matches!(err, AgentError::Conflict(_)), "{err}");
    old_primary.shutdown();
}

#[test]
fn split_brain_equal_epoch_promoted_standby_refuses_primary_replication() {
    let tmp = TempDir::new("split-brain");
    let repo = backup_one(&tmp, "data", "repo");
    let fence = axion_dr_agent::default_fence_path(&repo);
    write_fence(
        &fence,
        &FenceRecord {
            epoch: 2,
            promoted: false,
        },
    )
    .unwrap();
    let server = start_primary(&repo);
    assert_eq!(server.epoch(), 2);

    let standby_repo = tmp.join("standby-repo");
    let state = tmp.join("standby.state");
    write_fence(
        &axion_dr_agent::default_fence_path(&standby_repo),
        &FenceRecord {
            epoch: 2,
            promoted: true,
        },
    )
    .unwrap();
    let standby = plain_standby(server.local_addr(), &standby_repo, &state);
    let err = standby.sync_once().unwrap_err();
    assert!(matches!(err, AgentError::Conflict(_)), "{err}");
    assert!(err.to_string().contains("promoted"), "{err}");
    assert!(repo_files(&standby_repo.join("manifests")).is_empty());
    // Primary itself was not fenced (equal epoch), only replication refused.
    let health = health_check(
        &server.local_addr().to_string(),
        TOKEN,
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(health.epoch, 2);
    server.shutdown();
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
