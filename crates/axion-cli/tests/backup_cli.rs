use std::path::PathBuf;
use std::process::Command;

use axion_crypto::{CryptoAlgorithm, EncryptedEnv};
use axion_hal::{Environment, OsEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_cli(args: &[&str]) -> std::process::Output {
    run_cli_env(args, &[])
}

fn run_cli_env(args: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_axion"));
    cmd.args(args);
    for (key, value) in envs {
        cmd.env(key, value);
    }
    cmd.output().expect("failed to spawn axion cli")
}

fn write_secret(path: &std::path::Path, bytes: impl AsRef<[u8]>) {
    std::fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn unique_base(tag: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "axion-backup-cli-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    base
}

fn query_items<E: Environment>(env: &mut E) -> Vec<(i64, String)> {
    let mut engine = TableEngine::open(env, "axion").unwrap();
    let mut results = engine
        .execute_sql("SELECT id, name FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|row| match (row[0].clone(), row[1].clone()) {
                (Value::Int(id), Value::Text(name)) => (id, name),
                other => panic!("unexpected row {other:?}"),
            })
            .collect(),
        _ => panic!("expected rows"),
    }
}

#[test]
fn cli_backup_and_restore_roundtrip() {
    let base = std::env::temp_dir().join(format!(
        "axion-backup-cli-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&base);
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let restored = base.join("restored");

    let mut env = OsEnv::new(data.clone()).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');")
        .unwrap();
    engine.checkpoint(&mut env).unwrap();
    drop(engine);

    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(
        out.status.success(),
        "create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("Created full backup 1"));

    let out = run_cli(&[
        "backup",
        "list",
        "--repo",
        repo.to_str().unwrap(),
    ]);
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("backup 1"));
    assert!(stdout.contains("files=3"));

    let out = run_cli(&[
        "backup",
        "verify",
        "--repo",
        repo.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("verified"));

    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        restored.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(
        out.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Restored backup 1"));
    assert!(stdout.contains("items"));

    let mut restored_env = OsEnv::new(restored).unwrap();
    let mut restored_engine = TableEngine::open(&mut restored_env, "axion").unwrap();
    let mut results = restored_engine
        .execute_sql("SELECT id, name FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int(1), Value::Text("alpha".to_string())],
                    vec![Value::Int(2), Value::Text("beta".to_string())],
                ]
            );
        }
        _ => panic!("expected rows"),
    }

    let out = run_cli(&[
        "backup",
        "prune",
        "--repo",
        repo.to_str().unwrap(),
        "--keep",
        "1",
    ]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("Pruned backups []"));
}

#[test]
fn cli_backup_rewrap_raw_key_and_key_ring_providers() {
    let base = std::env::temp_dir().join(format!(
        "axion-backup-rewrap-cli-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&base);
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let restored = base.join("restored");

    let mut env = OsEnv::new(data.clone()).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha');")
        .unwrap();
    engine.checkpoint(&mut env).unwrap();
    drop(engine);

    let old_key = "11".repeat(32);
    let new_key = "22".repeat(32);
    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--key",
        &old_key,
    ]);
    assert!(
        out.status.success(),
        "create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = run_cli(&[
        "backup",
        "rewrap",
        "--repo",
        repo.to_str().unwrap(),
        "--old-key",
        &old_key,
        "--new-key",
        &new_key,
    ]);
    assert!(
        out.status.success(),
        "rewrap failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Rewrapped repository"), "{stdout}");
    assert!(stdout.contains("rotated 3 blobs and 1 manifests"), "{stdout}");

    let out = run_cli(&["backup", "verify", "--repo", repo.to_str().unwrap(), "--key", &new_key]);
    assert!(
        out.status.success(),
        "verify new failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run_cli(&["backup", "verify", "--repo", repo.to_str().unwrap(), "--key", &old_key]);
    assert!(!out.status.success(), "old key must no longer verify");

    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        restored.to_str().unwrap(),
        "--key",
        &new_key,
    ]);
    assert!(
        out.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut restored_env = OsEnv::new(restored).unwrap();
    let mut restored_engine = TableEngine::open(&mut restored_env, "axion").unwrap();
    let mut results = restored_engine
        .execute_sql("SELECT id FROM items;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, vec![vec![Value::Int(1)]]);
        }
        _ => panic!("expected rows"),
    }

    // File-based key-ring providers through the same CLI.
    let ring_repo = base.join("ring-repo");
    let old_ring = base.join("old.keys");
    let new_ring = base.join("new.keys");
    let hex_old = "33".repeat(32);
    let hex_new = "44".repeat(32);
    write_secret(&old_ring, format!("active=k1\nk1={hex_old}\n"));
    write_secret(&new_ring, format!("active=k2\nk2={hex_new}\n"));
    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        ring_repo.to_str().unwrap(),
        "--key-file",
        old_ring.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "ring create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run_cli(&[
        "backup",
        "rewrap",
        "--repo",
        ring_repo.to_str().unwrap(),
        "--old-key-file",
        old_ring.to_str().unwrap(),
        "--new-key-file",
        new_ring.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "ring rewrap failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run_cli(&[
        "backup",
        "verify",
        "--repo",
        ring_repo.to_str().unwrap(),
        "--key-file",
        new_ring.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "ring verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run_cli(&[
        "backup",
        "list",
        "--repo",
        ring_repo.to_str().unwrap(),
        "--key-file",
        new_ring.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "ring list failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("backup 1"));
    let out = run_cli(&[
        "backup",
        "prune",
        "--repo",
        ring_repo.to_str().unwrap(),
        "--key-file",
        new_ring.to_str().unwrap(),
        "--keep",
        "1",
    ]);
    assert!(
        out.status.success(),
        "ring prune failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}


#[test]
fn cli_encrypted_data_dir_backup_restore_verify_repair_workflow() {
    let base = unique_base("encdata");
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let restored = base.join("restored");
    let data_key = [0x5Au8; 32];
    let data_key_hex = "5a".repeat(32);
    let backup_key = "7c".repeat(32);
    let data_key_file = base.join("data.key");
    write_secret(&data_key_file, format!("{data_key_hex}\n"));

    // Seed an encrypted data directory with data readable through EncryptedEnv.
    {
        let env = OsEnv::new(data.clone()).unwrap();
        let mut env = EncryptedEnv::new(env, data_key);
        let mut engine = TableEngine::open(&mut env, "axion").unwrap();
        engine
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        engine
            .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
        engine.checkpoint(&mut env).unwrap();
        let mut graph = axion::graph::Graph::new();
        graph
            .add_node(
                1i64,
                "Person",
                std::collections::BTreeMap::from([(
                    "name".to_string(),
                    Value::Text("GraphSecret".to_string()),
                )]),
            )
            .unwrap();
        graph
            .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
            .unwrap();
        graph.add_node(2i64, "Person", std::collections::BTreeMap::new()).unwrap();
        graph
            .append_wal(&mut env, "graph.snap", "graph.wal")
            .unwrap();
    }

    // Backup the encrypted data directory into a separately encrypted repository.
    let out = run_cli_env(
        &[
            "backup",
            "create",
            "--data-dir",
            data.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--prefix",
            "axion",
            "--data-key-env",
            "AXION_DATA_KEY",
            "--key",
            &backup_key,
        ],
        &[("AXION_DATA_KEY", &data_key_hex)],
    );
    assert!(
        out.status.success(),
        "encrypted-data backup failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("Created full backup 1"));

    let out = run_cli(&[
        "backup",
        "verify",
        "--repo",
        repo.to_str().unwrap(),
        "--key",
        &backup_key,
    ]);
    assert!(
        out.status.success(),
        "backup verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("encrypted=true"));

    // Wrong data key must fail closed rather than reading encrypted files as plaintext.
    let bad_data_key = "99".repeat(32);
    let out = run_cli_env(
        &[
            "backup",
            "create",
            "--data-dir",
            data.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--data-key-env",
            "AXION_DATA_KEY",
        ],
        &[("AXION_DATA_KEY", &bad_data_key)],
    );
    assert!(!out.status.success(), "backup with wrong data key succeeded");

    // Restore into a new encrypted target using --data-key-file.
    let out = run_cli(
        &[
            "restore",
            "--repo",
            repo.to_str().unwrap(),
            "--data-dir",
            restored.to_str().unwrap(),
            "--prefix",
            "axion",
            "--data-key-file",
            data_key_file.to_str().unwrap(),
            "--key",
            &backup_key,
        ],
    );
    assert!(
        out.status.success(),
        "encrypted restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("Restored backup 1"));

    // Raw restored storage files must be encrypted (not plaintext).
    let mut checked_files = 0usize;
    for entry in std::fs::read_dir(&restored).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().to_string();
        if name == ".axion.lock" {
            continue;
        }
        let bytes = std::fs::read(entry.path()).unwrap();
        assert!(
            bytes.starts_with(&axion_crypto::ENCRYPTED_FILE_MAGIC.to_le_bytes()),
            "restored file {name} is not encrypted"
        );
        assert!(
            !bytes.windows(5).any(|w| w == b"alpha"),
            "plaintext leaked into {name}"
        );
        checked_files += 1;
    }
    assert!(checked_files > 0);
    {
        let env = OsEnv::new(restored.clone()).unwrap();
        let mut env = EncryptedEnv::new(env, data_key);
        assert_eq!(
            query_items(&mut env),
            vec![(1, "alpha".to_string()), (2, "beta".to_string())]
        );
        let graph = axion::graph::Graph::load_persistent(
            &mut env,
            "graph.snap",
            "graph.wal",
        )
        .unwrap();
        assert_eq!(graph.node_count(), 2);
    }

    // Verify works with the data key (env and file), and fails without/wrong key.
    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            restored.to_str().unwrap(),
            "--prefix",
            "axion",
            "--data-key-env",
            "AXION_DATA_KEY",
        ],
        &[("AXION_DATA_KEY", &data_key_hex)],
    );
    assert!(
        out.status.success(),
        "encrypted verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("verify prefix=axion ok=true"));
    let out = run_cli(&[
        "verify",
        "--data-dir",
        restored.to_str().unwrap(),
        "--prefix",
        "axion",
        "--data-key-file",
        data_key_file.to_str().unwrap(),
    ]);
    assert!(out.status.success());
    let out = run_cli(&["verify", "--data-dir", restored.to_str().unwrap()]);
    assert!(!out.status.success(), "verify without data key succeeded");
    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            restored.to_str().unwrap(),
            "--data-key-env",
            "AXION_DATA_KEY",
        ],
        &[("AXION_DATA_KEY", &bad_data_key)],
    );
    assert!(!out.status.success(), "verify with wrong data key succeeded");

    // Corrupt the encrypted WAL logically, then repair and verify again.
    let wal_name = std::fs::read_dir(&restored)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .find(|name| name.starts_with("axion.wal."))
        .expect("wal file present");
    {
        let env = OsEnv::new(restored.clone()).unwrap();
        let mut env = EncryptedEnv::new(env, data_key);
        let mut wal = env.open_file(&wal_name).unwrap();
        let len = wal.len().unwrap();
        wal.write_all_at(len, b"torn-tail").unwrap();
        wal.sync_all().unwrap();
    }
    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            restored.to_str().unwrap(),
            "--data-key-env",
            "AXION_DATA_KEY",
        ],
        &[("AXION_DATA_KEY", &data_key_hex)],
    );
    assert!(!out.status.success(), "verify missed torn encrypted WAL tail");
    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            restored.to_str().unwrap(),
            "--repair",
            "--data-key-env",
            "AXION_DATA_KEY",
        ],
        &[("AXION_DATA_KEY", &data_key_hex)],
    );
    assert!(
        out.status.success(),
        "encrypted repair failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("verify prefix=axion: OK"));
    {
        let env = OsEnv::new(restored.clone()).unwrap();
        let mut env = EncryptedEnv::new(env, data_key);
        assert_eq!(
            query_items(&mut env),
            vec![(1, "alpha".to_string()), (2, "beta".to_string())]
        );
    }
}

#[test]
fn cli_rejects_invalid_or_conflicting_data_keys() {
    let base = unique_base("badkey");
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let repo = base.join("repo");
    let key_file = base.join("data.key");
    write_secret(&key_file, "33".repeat(32));

    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--data-key-file",
        key_file.to_str().unwrap(),
        "--data-key-env",
        "AXION_DATA_KEY",
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("only one"));

    let short_key = base.join("short.key");
    write_secret(&short_key, "abcd");
    let out = run_cli(&[
        "verify",
        "--data-dir",
        data.to_str().unwrap(),
        "--data-key-file",
        short_key.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("64 hex"));

    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            data.to_str().unwrap(),
            "--data-key-env",
            "AXION_TEST_BAD_DATA_KEY",
        ],
        &[("AXION_TEST_BAD_DATA_KEY", &"zz".repeat(32))],
    );
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("non-hex"));

    let out = run_cli_env(
        &[
            "verify",
            "--data-dir",
            data.to_str().unwrap(),
            "--data-key-env",
            "AXION_TEST_MISSING_DATA_KEY",
        ],
        &[],
    );
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("is not set"));
}

#[test]
fn cli_restore_refuses_non_empty_target_unless_force() {
    let base = unique_base("restore-safety");
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let target = base.join("target");

    {
        let mut env = OsEnv::new(data.clone()).unwrap();
        let mut engine = TableEngine::open(&mut env, "axion").unwrap();
        engine
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        engine
            .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha');")
            .unwrap();
        engine.checkpoint(&mut env).unwrap();
    }
    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(
        out.status.success(),
        "create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("keep.txt"), b"do not delete").unwrap();
    std::fs::write(target.join("axion.old.tmp"), b"stale prefix file").unwrap();

    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        target.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(!out.status.success(), "restore into non-empty target succeeded");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("not empty"), "{stderr}");
    assert!(stderr.contains("--force"), "{stderr}");
    assert_eq!(std::fs::read(target.join("keep.txt")).unwrap(), b"do not delete");
    assert_eq!(
        std::fs::read(target.join("axion.old.tmp")).unwrap(),
        b"stale prefix file"
    );

    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        target.to_str().unwrap(),
        "--prefix",
        "axion",
        "--force",
    ]);
    assert!(
        out.status.success(),
        "force restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(std::fs::read(target.join("keep.txt")).unwrap(), b"do not delete");
    assert!(!target.join("axion.old.tmp").exists());

    let mut env = OsEnv::new(target).unwrap();
    assert_eq!(query_items(&mut env), vec![(1, "alpha".to_string())]);
}

#[test]
fn cli_aes_cipher_data_dir_backup_restore_and_fips_fail_closed() {
    let base = std::env::temp_dir().join(format!(
        "axion-backup-aes-cli-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let restored = base.join("restored");
    let data_key = [0x5Bu8; 32];
    let data_hex = "5b".repeat(32);
    let data_key_file = base.join("data.key");
    write_secret(&data_key_file, format!("{data_hex}\n"));

    {
        let env = OsEnv::new(data.clone()).unwrap();
        let mut env = EncryptedEnv::new_with_algorithm(env, data_key, CryptoAlgorithm::Aes256Gcm);
        let mut engine = TableEngine::open(&mut env, "axion").unwrap();
        engine
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        engine
            .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
        engine.checkpoint(&mut env).unwrap();
        drop(engine);
    }
    let key = "66".repeat(32);
    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--key",
        &key,
        "--cipher",
        "aes-256-gcm",
        "--data-key-file",
        data_key_file.to_str().unwrap(),
        "--data-cipher",
        "aes-256-gcm",
    ]);
    assert!(
        out.status.success(),
        "create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let manifest = std::fs::read(base.join("repo/manifests/0000000000000001.manifest")).unwrap();
    assert_eq!(&manifest[0..4], b"ECXA");
    assert_eq!(u32::from_le_bytes(manifest[4..8].try_into().unwrap()), 2);

    let out = run_cli(&[
        "backup",
        "verify",
        "--repo",
        repo.to_str().unwrap(),
        "--key",
        &key,
    ]);
    assert!(
        out.status.success(),
        "verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        restored.to_str().unwrap(),
        "--key",
        &key,
        "--data-key-file",
        data_key_file.to_str().unwrap(),
        "--data-cipher",
        "aes-256-gcm",
    ]);
    assert!(
        out.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut env = EncryptedEnv::new_with_algorithm(
        OsEnv::new(restored.clone()).unwrap(),
        data_key,
        CryptoAlgorithm::Aes256Gcm,
    );
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
        }
        _ => panic!("expected rows"),
    }
    for entry in std::fs::read_dir(&restored).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().unwrap() == ".axion.lock" {
            continue;
        }
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[0..4], b"FEXA", "{}", path.display());
        assert_eq!(u32::from_le_bytes(bytes[4..8].try_into().unwrap()), 2);
    }

    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        base.join("fips-repo").to_str().unwrap(),
        "--key",
        &key,
        "--cipher",
        "aes-256-gcm",
        "--fips-mode",
    ]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--kms-url"), "{stderr}");

    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        base.join("fips-repo2").to_str().unwrap(),
        "--key",
        &key,
        "--cipher",
        "xchacha20-poly1305",
        "--fips-mode",
        "--kms-url",
        "http://127.0.0.1:1",
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("aes-256-gcm"));
}


#[test]
fn cli_backup_restore_captures_graph_snapshot_and_wal_sidecars() {
    let base = unique_base("graph");
    let _guard = TempDirGuard(base.clone());
    let data = base.join("data");
    let repo = base.join("repo");
    let restored = base.join("restored");

    {
        let mut db = axion::Axion::open_with_profile(&data, "graph").unwrap();
        db.execute_graph_sql(
            "CREATE NODE 1 :Person {name: 'Alice'}; CREATE NODE 2 :Person {name: 'Bob'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2",
        )
        .unwrap();
    }
    let out = run_cli(&[
        "backup",
        "create",
        "--data-dir",
        data.to_str().unwrap(),
        "--repo",
        repo.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(
        out.status.success(),
        "graph backup create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Post-backup graph mutations must not be in the restored backup.
    {
        let mut db = axion::Axion::open_with_profile(&data, "graph").unwrap();
        db.execute_graph_sql("CREATE NODE 3 :Person {name: 'Cara'}")
            .unwrap();
    }
    let out = run_cli(&[
        "restore",
        "--repo",
        repo.to_str().unwrap(),
        "--data-dir",
        restored.to_str().unwrap(),
        "--prefix",
        "axion",
    ]);
    assert!(
        out.status.success(),
        "graph restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(restored.join("graph.snap").is_file());
    assert!(restored.join("graph.wal").is_file());
    let db = axion::Axion::open_with_profile(&restored, "graph").unwrap();
    assert_eq!(db.graph().unwrap().node_count(), 2);
    assert_eq!(db.graph().unwrap().edge_count(), 1);
    assert!(!db
        .graph()
        .unwrap()
        .contains_node(&axion::graph::GraphId::Int(3)));
}
