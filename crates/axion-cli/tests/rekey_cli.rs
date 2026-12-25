use std::fs;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use axion_crypto::{CryptoAlgorithm, EncryptedEnv};
use axion_hal::{Environment, OsEnv};
use axion_schema::{QueryResult, TableEngine, Value};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn unique_base(tag: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "axion-rekey-cli-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();
    base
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

fn write_key(dir: &Path, name: &str, key: &[u8; 32]) -> PathBuf {
    let path = dir.join(name);
    let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
    fs::write(&path, format!("{hex}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

fn make_encrypted_data(data: &Path, key: [u8; 32]) {
    let mut env = EncryptedEnv::new(OsEnv::new(data.to_path_buf()).unwrap(), key);
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');")
        .unwrap();
    engine.checkpoint(&mut env).unwrap();
    engine
        .execute_sql("INSERT INTO items (id, name) VALUES (3, 'gamma');")
        .unwrap();
    drop(engine);
    let _ = env;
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

fn raw_files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap() != ".axion.lock")
        .map(|p| {
            (
                p.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(&p).unwrap(),
            )
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries
}

#[test]
fn rekey_roundtrip_preserves_source_and_fails_closed_on_wrong_keys() {
    let base = unique_base("roundtrip");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out = base.join("out");
    let old_key = [0x11u8; 32];
    let new_key = [0x22u8; 32];
    let wrong_key = [0x33u8; 32];
    make_encrypted_data(&src, old_key);
    let before = raw_files(&src);
    let names: Vec<&str> = before.iter().map(|(name, _)| name.as_str()).collect();
    assert!(
        names.iter().any(|n| n.contains(".sst.")),
        "missing SST: {names:?}"
    );
    assert!(
        names.iter().any(|n| n.contains(".wal.")),
        "missing WAL: {names:?}"
    );
    let expected_rows = vec![
        (1, "alpha".to_string()),
        (2, "beta".to_string()),
        (3, "gamma".to_string()),
    ];

    let old_file = write_key(&base, "old.key", &old_key);
    let env_name = format!("AXION_REKEY_NEW_KEY_{}", std::process::id());
    let new_hex: String = new_key.iter().map(|b| format!("{b:02x}")).collect();
    let out_arg = out.to_str().unwrap();
    let src_arg = src.to_str().unwrap();
    let out_result = run_cli_env(
        &[
            "rekey",
            "--data-dir",
            src_arg,
            "--out",
            out_arg,
            "--old-data-key-file",
            old_file.to_str().unwrap(),
            "--new-data-key-env",
            &env_name,
            "--prefix",
            "axion",
        ],
        &[(&env_name, &new_hex)],
    );
    assert!(
        out_result.status.success(),
        "rekey failed: {}",
        String::from_utf8_lossy(&out_result.stderr)
    );
    let stdout = String::from_utf8_lossy(&out_result.stdout);
    assert!(stdout.contains("Rekeyed"), "{stdout}");
    assert!(stdout.contains("verified"), "{stdout}");
    assert!(!out.join(".axion-rekey.state").exists());
    assert_eq!(raw_files(&src), before, "source data dir was modified");
    assert_eq!(raw_files(&out).len(), before.len());
    assert_eq!(
        raw_files(&out)
            .iter()
            .map(|(n, _)| n.clone())
            .collect::<Vec<_>>(),
        before.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>()
    );

    let mut new_env = EncryptedEnv::new(OsEnv::new(out.clone()).unwrap(), new_key);
    assert_eq!(query_items(&mut new_env), expected_rows);
    let mut old_env = EncryptedEnv::new(OsEnv::new(src.clone()).unwrap(), old_key);
    assert_eq!(query_items(&mut old_env), expected_rows);

    let mut wrong_new = EncryptedEnv::new(OsEnv::new(out.clone()).unwrap(), old_key);
    assert!(TableEngine::open(&mut wrong_new, "axion").is_err());
    let mut wrong_old = EncryptedEnv::new(OsEnv::new(src.clone()).unwrap(), wrong_key);
    assert!(TableEngine::open(&mut wrong_old, "axion").is_err());

    let bad_out = base.join("bad-out");
    let bad = run_cli(&[
        "rekey",
        "--data-dir",
        src_arg,
        "--out",
        bad_out.to_str().unwrap(),
        "--old-data-key-file",
        write_key(&base, "wrong.key", &wrong_key).to_str().unwrap(),
        "--new-data-key-file",
        write_key(&base, "new.key", &new_key).to_str().unwrap(),
    ]);
    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(
        stderr.contains("old data key") || stderr.contains("not encrypted"),
        "{stderr}"
    );
    assert!(!bad_out.exists(), "output created despite wrong old key");

    let help = run_cli(&["--help"]);
    let help_text = format!(
        "{}{}",
        String::from_utf8_lossy(&help.stdout),
        String::from_utf8_lossy(&help.stderr)
    );
    for needle in [
        "axion rekey",
        "--old-data-key-file",
        "--old-data-key-env",
        "--new-data-key-file",
        "--new-data-key-env",
    ] {
        assert!(help_text.contains(needle), "help missing {needle}");
    }
}

#[test]
fn rekey_refuses_non_empty_output_and_force_only_cleans_marked_runs() {
    let base = unique_base("output");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let old_key = [0x44u8; 32];
    let new_key = [0x55u8; 32];
    make_encrypted_data(&src, old_key);
    let old_file = write_key(&base, "old.key", &old_key);
    let new_file = write_key(&base, "new.key", &new_key);

    let blocked = base.join("blocked");
    fs::create_dir_all(&blocked).unwrap();
    fs::write(blocked.join("keep.txt"), b"unrelated").unwrap();
    let out = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        blocked.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not empty"));
    assert_eq!(fs::read(blocked.join("keep.txt")).unwrap(), b"unrelated");

    let forced = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        blocked.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
        "--force",
    ]);
    assert!(!forced.status.success());
    let stderr = String::from_utf8_lossy(&forced.stderr);
    assert!(
        stderr.contains("--force") || stderr.contains("not empty"),
        "{stderr}"
    );
    assert_eq!(fs::read(blocked.join("keep.txt")).unwrap(), b"unrelated");
    assert!(!blocked.join(".axion-rekey.state").exists());
}

#[test]
fn rekey_corrupt_source_marks_failed_output_and_force_recovers() {
    let base = unique_base("corrupt");
    let _guard = TempDirGuard(base.clone());
    let bad_src = base.join("bad-src");
    let good_src = base.join("good-src");
    let out = base.join("out");
    let old_key = [0x66u8; 32];
    let new_key = [0x77u8; 32];
    make_encrypted_data(&bad_src, old_key);
    make_encrypted_data(&good_src, old_key);
    let old_file = write_key(&base, "old.key", &old_key);
    let new_file = write_key(&base, "new.key", &new_key);

    let largest = raw_files(&bad_src)
        .into_iter()
        .filter(|(name, _)| name != ".axion.lock")
        .max_by_key(|(_, bytes)| bytes.len())
        .expect("source file");
    assert!(
        largest.1.len() > 100,
        "source file too small to corrupt body"
    );
    let corrupt_path = bad_src.join(&largest.0);
    {
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&corrupt_path)
            .unwrap();
        f.seek(SeekFrom::Start(100)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(100)).unwrap();
        use std::io::Write;
        f.write_all(&byte).unwrap();
    }

    let failed = run_cli(&[
        "rekey",
        "--data-dir",
        bad_src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!failed.status.success());
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("rekey failed") || stderr.contains("authentication failed"),
        "{stderr}"
    );
    let marker = fs::read_to_string(out.join(".axion-rekey.state")).unwrap();
    assert!(marker.starts_with("status=failed\n"), "{marker}");
    assert!(marker.contains("reason="), "{marker}");

    let refused = run_cli(&[
        "rekey",
        "--data-dir",
        good_src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--force"));

    let recovered = run_cli(&[
        "rekey",
        "--data-dir",
        good_src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
        "--force",
    ]);
    assert!(
        recovered.status.success(),
        "forced recovery failed: {}",
        String::from_utf8_lossy(&recovered.stderr)
    );
    assert!(!out.join(".axion-rekey.state").exists());
    let mut env = EncryptedEnv::new(OsEnv::new(out).unwrap(), new_key);
    assert_eq!(
        query_items(&mut env),
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string())
        ]
    );
}

#[cfg(unix)]
#[test]
fn running_server_lock_blocks_rekey() {
    let base = unique_base("lock");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out = base.join("out");
    let old_key = [0x88u8; 32];
    let new_key = [0x99u8; 32];
    make_encrypted_data(&src, old_key);
    let old_file = write_key(&base, "old.key", &old_key);
    let new_file = write_key(&base, "new.key", &new_key);
    let config = base.join("serve.json");
    fs::write(
        &config,
        format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"data_key_file":{},"maintenance_interval_ms":0}}"#,
            serde_json_string(src.to_str().unwrap()),
            serde_json_string(old_file.to_str().unwrap())
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_axion"))
        .arg("serve")
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    if !line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:") {
        let _ = child.kill();
        panic!("serve failed to start: {line:?}");
    }

    let result = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    let _ = child.kill();
    let _ = child.wait();
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        stderr.contains("locked by another AxionDB process"),
        "{stderr}"
    );
    assert!(!out.exists(), "output created while source was locked");
}

fn serde_json_string(raw: &str) -> String {
    let mut out = String::from("\"");
    for ch in raw.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[test]
fn rekey_migrates_between_xchacha_and_aes_data_ciphers() {
    let base = unique_base("cipher");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out_aes = base.join("out-aes");
    let out_back = base.join("out-back");
    let key = [0x71u8; 32];
    let key2 = [0x72u8; 32];
    make_encrypted_data(&src, key);
    let src_old = write_key(&base, "src.key", &key);
    let new_key_file = write_key(&base, "new.key", &key2);

    let out = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        out_aes.to_str().unwrap(),
        "--old-data-key-file",
        src_old.to_str().unwrap(),
        "--new-data-key-file",
        new_key_file.to_str().unwrap(),
        "--data-cipher",
        "aes-256-gcm",
    ]);
    assert!(
        out.status.success(),
        "aes rekey failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let aes_files = raw_files(&out_aes);
    assert!(!aes_files.is_empty());
    for (name, bytes) in &aes_files {
        assert_eq!(&bytes[0..4], b"FEXA", "unexpected magic in {name}");
        assert_eq!(u32::from_le_bytes(bytes[4..8].try_into().unwrap()), 2);
    }
    let mut env = EncryptedEnv::new_with_algorithm(
        OsEnv::new(out_aes.clone()).unwrap(),
        key2,
        CryptoAlgorithm::Aes256Gcm,
    );
    assert_eq!(
        query_items(&mut env),
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );

    let back_old = write_key(&base, "back-old.key", &key2);
    let back_new = write_key(&base, "back-new.key", &key);
    let out = run_cli(&[
        "rekey",
        "--data-dir",
        out_aes.to_str().unwrap(),
        "--out",
        out_back.to_str().unwrap(),
        "--old-data-key-file",
        back_old.to_str().unwrap(),
        "--new-data-key-file",
        back_new.to_str().unwrap(),
    ]);
    assert!(
        out.status.success(),
        "back rekey failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for (_name, bytes) in raw_files(&out_back) {
        assert_eq!(u32::from_le_bytes(bytes[4..8].try_into().unwrap()), 1);
    }
    let mut env = EncryptedEnv::new(OsEnv::new(out_back.clone()).unwrap(), key);
    assert_eq!(query_items(&mut env).len(), 3);

    let fips_out = base.join("fips-out");
    let out = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        fips_out.to_str().unwrap(),
        "--old-data-key-file",
        src_old.to_str().unwrap(),
        "--new-data-key-file",
        new_key_file.to_str().unwrap(),
        "--data-cipher",
        "aes-256-gcm",
        "--fips-mode",
    ]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("fips-mode"));
}

#[test]
fn rekey_reencrypts_ha_metadata_with_separate_ha_keys() {
    use axion_ha::state::{self, LogEntry, NodeState, SnapshotMeta, ROLE_PRIMARY};
    use axion_ha::HaEncryption;

    let base = unique_base("ha_rekey");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out = base.join("out");
    let old_key = [0x61u8; 32];
    let new_key = [0x62u8; 32];
    let old_ha_key = [0x71u8; 32];
    let new_ha_key = [0x72u8; 32];
    make_encrypted_data(&src, old_key);

    let old_ha = HaEncryption::new(old_ha_key, CryptoAlgorithm::XChaCha20Poly1305);
    let new_ha = HaEncryption::new(new_ha_key, CryptoAlgorithm::Aes256Gcm);
    let st = NodeState::new("a", ROLE_PRIMARY, 3, 1);
    state::save_state_with_encryption(&src, &st, Some(&old_ha)).unwrap();
    let payload = b"abc";
    let meta = SnapshotMeta {
        index: 2,
        lsn: 2,
        log_epoch: 2,
        bytes: payload.len() as u64,
        crc32c: axion_hal::crc32c(payload),
        state_checksum: 7,
    };
    state::write_snapshot_file_with_encryption(&src, &meta, payload, Some(&old_ha)).unwrap();
    let entry = LogEntry {
        index: 1,
        epoch: 1,
        primary_lsn: 1,
        payload: vec![1, 2, 3, 4],
    };
    let log_path = src.join(".axion-ha-log");
    state::append_log_with_encryption(&log_path, &[entry.clone()], Some(&old_ha)).unwrap();
    for name in [".axion-ha-state", ".axion-ha-log", ".axion-ha-snapshot"] {
        let bytes = fs::read(src.join(name)).unwrap();
        assert_eq!(&bytes[..4], b"AXHE", "{name}");
    }

    let old_data_key_file = write_key(&base, "old.key", &old_key);
    let new_data_key_file = write_key(&base, "new.key", &new_key);
    let old_ha_key_file = write_key(&base, "old-ha.key", &old_ha_key);
    let new_ha_key_file = write_key(&base, "new-ha.key", &new_ha_key);
    let result = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_data_key_file.to_str().unwrap(),
        "--new-data-key-file",
        new_data_key_file.to_str().unwrap(),
        "--old-ha-key-file",
        old_ha_key_file.to_str().unwrap(),
        "--new-ha-key-file",
        new_ha_key_file.to_str().unwrap(),
        "--data-cipher",
        "aes-256-gcm",
    ]);
    assert!(
        result.status.success(),
        "rekey failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let loaded = state::load_state_with_encryption(&out, Some(&new_ha))
        .unwrap()
        .unwrap();
    assert_eq!(loaded, st);
    assert!(state::load_state_with_encryption(&out, Some(&old_ha)).is_err());
    let entries =
        state::read_log_with_encryption(&out.join(".axion-ha-log"), Some(&new_ha)).unwrap();
    assert_eq!(entries, vec![entry]);
    let (read_meta, read_payload) = state::read_snapshot_file_with_encryption(&out, Some(&new_ha))
        .unwrap()
        .unwrap();
    assert_eq!(read_meta, meta);
    assert_eq!(read_payload, payload);

    // Wrong HA key source fails closed before creating output.
    let bad_out = base.join("bad-ha-out");
    let bad = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        bad_out.to_str().unwrap(),
        "--old-data-key-file",
        old_data_key_file.to_str().unwrap(),
        "--new-data-key-file",
        new_data_key_file.to_str().unwrap(),
        "--old-ha-key-file",
        new_ha_key_file.to_str().unwrap(),
        "--new-ha-key-file",
        new_ha_key_file.to_str().unwrap(),
    ]);
    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(
        stderr.contains("HA") || stderr.contains("authentication"),
        "{stderr}"
    );
    assert!(!bad_out.exists());
}


fn sync_batch(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

fn sync_request(
    addr: std::net::SocketAddr,
    path: &str,
    body: &[u8],
) -> (String, Vec<u8>) {
    use std::io::{Read as _, Write as _};
    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| p + 4)
        .unwrap_or(response.len());
    (
        String::from_utf8_lossy(&response[..split]).into_owned(),
        response[split..].to_vec(),
    )
}

fn write_sync_tree(sync_dir: &Path, key: Option<[u8; 32]>) {
    use axion_sync::{
        encode_message, CommitUnit, NodeId, RowKey, RowPatch, SchemaVersion, SyncMessage, TxId,
        TxTime,
    };
    let config = axion_sync_server::SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.to_path_buf(),
        static_root: sync_dir.parent().unwrap().to_path_buf(),
        data_key: key,
        ..axion_sync_server::SyncServerConfig::default()
    };
    let mut server = axion_sync_server::SyncServer::bind(config).unwrap();
    let addr = server.local_addr();
    let commit = encode_message(&SyncMessage::Commit(CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([7; 16]),
        },
        schema_version: SchemaVersion(1),
        patches: vec![RowPatch::new(RowKey::new("todos", b"1".to_vec()))
            .set("title", Value::Text("sync-rekey-secret".into()))],
        read_proofs: Vec::new(),
    }));
    let (head, _) = sync_request(addr, "/sync", &sync_batch(&[commit]));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let (head, _) = sync_request(addr, "/search/index", br#"{"index":"notes"}"#);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let (head, _) = sync_request(
        addr,
        "/search/upsert",
        br#"{"index":"notes","id":"d1","text":"search secret"}"#,
    );
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    server.stop().unwrap();
}

fn sync_health_and_indexes(sync_dir: &Path, key: Option<[u8; 32]>) -> Result<(String, String), String> {
    use std::io::{Read as _, Write as _};
    let config = axion_sync_server::SyncServerConfig {
        addr: "127.0.0.1:0".to_string(),
        data_dir: sync_dir.to_path_buf(),
        static_root: sync_dir.parent().unwrap().to_path_buf(),
        data_key: key,
        ..axion_sync_server::SyncServerConfig::default()
    };
    let mut server = axion_sync_server::SyncServer::bind(config).map_err(|e| e.to_string())?;
    let addr = server.local_addr();
    let get = |path: &str| -> (String, Vec<u8>) {
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        let split = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|p| p + 4)
            .unwrap_or(response.len());
        (
            String::from_utf8_lossy(&response[..split]).into_owned(),
            response[split..].to_vec(),
        )
    };
    let (head, body) = get("/health");
    if !head.starts_with("HTTP/1.1 200 OK") {
        let _ = server.stop();
        return Err(format!("health failed: {head}"));
    }
    let (head, indexes) = get("/search/indexes");
    if !head.starts_with("HTTP/1.1 200 OK") {
        let _ = server.stop();
        return Err(format!("search indexes failed: {head}"));
    }
    let _ = server.stop();
    Ok((
        String::from_utf8_lossy(&body).into_owned(),
        String::from_utf8_lossy(&indexes).into_owned(),
    ))
}

#[test]
fn rekey_migrates_encrypted_sync_subtree_and_rejects_wrong_key_or_downgrade() {
    let base = unique_base("sync_rekey");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out = base.join("out");
    let old_key = [0xa1u8; 32];
    let new_key = [0xb2u8; 32];
    let wrong_key = [0xc3u8; 32];
    make_encrypted_data(&src, old_key);
    write_sync_tree(&src.join("sync"), Some(old_key));
    assert!(src.join("sync").join(".axion-sync-encrypted").exists());
    let marker_before = fs::read(src.join("sync").join(".axion-sync-encrypted")).unwrap();

    let old_file = write_key(&base, "old.key", &old_key);
    let new_file = write_key(&base, "new.key", &new_key);
    let result = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(
        result.status.success(),
        "sync rekey failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!out.join(".axion-rekey.state").exists());
    let marker_after = fs::read(out.join("sync").join(".axion-sync-encrypted")).unwrap();
    assert_eq!(marker_after, marker_before);
    for entry in fs::read_dir(out.join("sync")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        let bytes = fs::read(entry.path()).unwrap();
        if name == ".axion-sync-encrypted" {
            continue;
        }
        assert_eq!(
            &bytes[..4],
            &axion_crypto::ENCRYPTED_FILE_MAGIC.to_le_bytes(),
            "{name}"
        );
        assert!(
            !bytes.windows(17).any(|w| w == b"sync-rekey-secret"),
            "plaintext leaked in {name}"
        );
    }
    let (health, indexes) = sync_health_and_indexes(&out.join("sync"), Some(new_key)).unwrap();
    assert_eq!(health, r#"{"ok":true,"seq":1}"#);
    assert!(indexes.contains("notes"), "{indexes}");
    // Wrong key and missing-key downgrade both fail closed on the rekeyed tree.
    assert!(sync_health_and_indexes(&out.join("sync"), Some(wrong_key)).is_err());
    assert!(sync_health_and_indexes(&out.join("sync"), None).is_err());

    // Wrong old key must fail before creating output.
    let wrong_out = base.join("wrong-out");
    let bad = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        wrong_out.to_str().unwrap(),
        "--old-data-key-file",
        write_key(&base, "wrong.key", &wrong_key).to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!bad.status.success());
    assert!(!wrong_out.exists());

    // Source root uses old_key but sync subtree uses a different key: fails sync preflight.
    let mixed = base.join("mixed");
    make_encrypted_data(&mixed, old_key);
    write_sync_tree(&mixed.join("sync"), Some(wrong_key));
    let mixed_out = base.join("mixed-out");
    let bad = run_cli(&[
        "rekey",
        "--data-dir",
        mixed.to_str().unwrap(),
        "--out",
        mixed_out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(
        stderr.contains("old data key") || stderr.contains("sync/"),
        "{stderr}"
    );
    assert!(!mixed_out.exists());

    // Plaintext/unmarked sync subtree is rejected (no silent encryption/downgrade).
    let plain = base.join("plain");
    make_encrypted_data(&plain, old_key);
    write_sync_tree(&plain.join("sync"), None);
    assert!(!plain.join("sync").join(".axion-sync-encrypted").exists());
    let plain_out = base.join("plain-out");
    let bad = run_cli(&[
        "rekey",
        "--data-dir",
        plain.to_str().unwrap(),
        "--out",
        plain_out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(stderr.contains(".axion-sync-encrypted"), "{stderr}");
    assert!(!plain_out.exists());
}


#[test]
fn rekey_reencrypts_graph_snapshot_and_wal_sidecars() {
    let base = unique_base("graph_rekey");
    let _guard = TempDirGuard(base.clone());
    let src = base.join("src");
    let out = base.join("out");
    let old_key = [0x41u8; 32];
    let new_key = [0x42u8; 32];
    make_encrypted_data(&src, old_key);
    {
        let mut env = EncryptedEnv::new(OsEnv::new(src.clone()).unwrap(), old_key);
        let mut graph = axion::graph::Graph::new();
        graph
            .checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
            .unwrap();
        graph
            .add_node(
                1i64,
                "Person",
                std::collections::BTreeMap::from([(
                    "name".to_string(),
                    Value::Text("RekeyGraphSecret".to_string()),
                )]),
            )
            .unwrap();
        graph.add_node(2i64, "Person", std::collections::BTreeMap::new()).unwrap();
        graph
            .add_edge(10i64, "KNOWS", 1i64, 2i64, std::collections::BTreeMap::new())
            .unwrap();
        graph
            .append_wal(&mut env, "graph.snap", "graph.wal")
            .unwrap();
    }
    let old_file = write_key(&base, "old.key", &old_key);
    let new_file = write_key(&base, "new.key", &new_key);
    let out_result = run_cli(&[
        "rekey",
        "--data-dir",
        src.to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--old-data-key-file",
        old_file.to_str().unwrap(),
        "--new-data-key-file",
        new_file.to_str().unwrap(),
    ]);
    assert!(
        out_result.status.success(),
        "graph rekey failed: {}",
        String::from_utf8_lossy(&out_result.stderr)
    );
    for name in ["graph.snap", "graph.wal"] {
        let bytes = fs::read(out.join(name)).unwrap();
        assert!(
            bytes.starts_with(&axion_crypto::ENCRYPTED_FILE_MAGIC.to_le_bytes()),
            "{name} not encrypted after rekey"
        );
        assert!(
            !bytes.windows(16).any(|w| w == b"RekeyGraphSecret"),
            "plaintext graph data leaked into rekeyed {name}"
        );
    }
    let mut env = EncryptedEnv::new(OsEnv::new(out.clone()).unwrap(), new_key);
    let graph = axion::graph::Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
    assert_eq!(graph.node_count(), 2);
    assert_eq!(graph.edge_count(), 1);
    let mut wrong = EncryptedEnv::new(OsEnv::new(out).unwrap(), old_key);
    assert!(axion::graph::Graph::load_persistent(&mut wrong, "graph.snap", "graph.wal").is_err());
}
