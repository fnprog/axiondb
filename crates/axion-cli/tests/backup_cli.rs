use std::path::PathBuf;
use std::process::Command;

use axion_hal::OsEnv;
use axion_schema::{QueryResult, TableEngine, Value};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_cli(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_axion"))
        .args(args)
        .output()
        .expect("failed to spawn axion cli")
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
    std::fs::write(&old_ring, format!("active=k1\nk1={hex_old}\n")).unwrap();
    std::fs::write(&new_ring, format!("active=k2\nk2={hex_new}\n")).unwrap();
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
