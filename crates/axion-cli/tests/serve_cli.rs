use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn axion() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axion"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cli_serve_it_{}_{}",
            tag,
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_config(dir: &TempDir, body: &str) -> PathBuf {
    let path = dir.path().join("serve.json");
    fs::write(&path, body).unwrap();
    path
}

#[test]
fn help_documents_serve_flags_and_config_schema() {
    let output = axion().arg("--help").output().unwrap();
    assert!(output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for flag in [
        "--config",
        "--tls-cert",
        "--tls-key",
        "--require-tls",
        "--user-file",
        "--jwt-hs256-secret",
        "--jwks-file",
        "--oidc-discovery-url",
        "--oidc-tls-ca-file",
        "--data-key-file",
        "--data-key-env",
        "--require-auth",
        "--api-keys-file",
        "--audit-file",
        "--quota-file",
        "--metrics-file",
        "--max-connections",
        "--read-timeout-ms",
        "--write-timeout-ms",
        "--idle-timeout-ms",
        "--shutdown-grace-ms",
        "--allow-insecure",
    ] {
        assert!(text.contains(flag), "help missing {flag}:\n{text}");
    }
}

#[test]
fn invalid_config_exits_nonzero_before_binding_or_creating_data_dir() {
    let dir = TempDir::new("invalid");
    let data_dir = dir.path().join("data");
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"unknown_key":true}}"#,
            serde_string(data_dir.to_str().unwrap())
        ),
    );
    let output = axion()
        .arg("serve")
        .arg("--config")
        .arg(&config)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("unknown config key"), "{stderr}");
    assert!(!data_dir.exists(), "data dir created despite invalid config");
}

#[test]
fn non_loopback_bind_without_tls_or_override_exits_nonzero_before_bind() {
    let dir = TempDir::new("nonloop");
    let data_dir = dir.path().join("data");
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"0.0.0.0:0","data_dir":{}}}"#,
            serde_string(data_dir.to_str().unwrap())
        ),
    );
    let output = axion()
        .arg("serve")
        .arg("--config")
        .arg(&config)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("non-loopback"), "{stderr}");
    assert!(!data_dir.exists(), "data dir created despite refusal");
}

#[test]
fn ephemeral_encrypted_loopback_serve_smoke() {
    let dir = TempDir::new("serve");
    let data_dir = dir.path().join("data");
    let key_file = dir.path().join("data.key");
    fs::write(&key_file, "22".repeat(32)).unwrap();
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"data_key_file":{},"maintenance_interval_ms":0,"users":["alice:read_only:pw"]}}"#,
            serde_string(data_dir.to_str().unwrap()),
            serde_string(key_file.to_str().unwrap())
        ),
    );
    let mut child = axion()
        .arg("serve")
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    let read = stdout.read_line(&mut line);
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    assert!(read.is_ok(), "failed reading server stdout: {read:?}");
    if output.status.success() || line.is_empty() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!("serve failed before listening: status={:?} stderr={stderr}", output.status);
    }
    assert!(
        line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {line:?}"
    );
    assert!(line.contains("storage: encrypted"), "line: {line}");
    assert!(data_dir.exists(), "data dir not created");
}

#[cfg(unix)]
#[test]
fn sigterm_gracefully_flushes_ops_state_and_exits_zero() {
    let dir = TempDir::new("sigterm");
    let data_dir = dir.path().join("data");
    let state_dir = dir.path().join("state");
    let api_keys = state_dir.join("api_keys.json");
    let audit = state_dir.join("audit.jsonl");
    let quota = state_dir.join("quotas.json");
    let metrics = state_dir.join("metrics.json");
    let config = write_config(
        &dir,
        &format!(
            concat!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"#,
                r#""api_keys_file":{},"audit_file":{},"quota_file":{},"metrics_file":{},"#,
                r#""max_connections":4,"read_timeout_ms":5000,"write_timeout_ms":5000,"#,
                r#""idle_timeout_ms":10000,"shutdown_grace_ms":1000}}"#
            ),
            serde_string(data_dir.to_str().unwrap()),
            serde_string(api_keys.to_str().unwrap()),
            serde_string(audit.to_str().unwrap()),
            serde_string(quota.to_str().unwrap()),
            serde_string(metrics.to_str().unwrap())
        ),
    );
    let mut child = axion()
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
    assert!(
        line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {line:?}"
    );

    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGTERM");
    let deadline = Instant::now() + Duration::from_secs(10);
    let exit_status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("server did not exit after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    assert!(exit_status.success(), "status={exit_status:?} stderr={stderr}");
    for path in [&api_keys, &audit, &quota, &metrics] {
        assert!(path.is_file(), "state file not flushed: {}", path.display());
    }
}

#[cfg(unix)]
#[test]
fn serve_lock_blocks_offline_cli_and_releases_on_shutdown() {
    let dir = TempDir::new("lock");
    let data_dir = dir.path().join("data");
    let repo_dir = dir.path().join("repo");
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0}}"#,
            serde_string(data_dir.to_str().unwrap())
        ),
    );
    let mut child = axion()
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
    assert!(
        line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {line:?}"
    );

    let backup = axion()
        .args([
            "backup",
            "create",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--repo",
            repo_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!backup.status.success(), "backup succeeded while serve held lock");
    let stderr = String::from_utf8_lossy(&backup.stderr);
    assert!(stderr.contains("locked by another AxionDB process"), "{stderr}");

    let verify = axion()
        .args(["verify", "--data-dir", data_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!verify.status.success(), "verify succeeded while serve held lock");
    let stderr = String::from_utf8_lossy(&verify.stderr);
    assert!(stderr.contains("locked by another AxionDB process"), "{stderr}");

    let restore = axion()
        .args([
            "restore",
            "--repo",
            repo_dir.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--force",
        ])
        .output()
        .unwrap();
    assert!(!restore.status.success(), "restore succeeded while serve held lock");
    let stderr = String::from_utf8_lossy(&restore.stderr);
    assert!(stderr.contains("locked by another AxionDB process"), "{stderr}");

    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGTERM");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "serve exited with {status:?}");
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("server did not exit after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let backup = axion()
        .args([
            "backup",
            "create",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--repo",
            repo_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        backup.status.success(),
        "backup failed after lock release: {}",
        String::from_utf8_lossy(&backup.stderr)
    );
    let verify = axion()
        .args(["verify", "--data-dir", data_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        verify.status.success(),
        "verify failed after lock release: {}",
        String::from_utf8_lossy(&verify.stderr)
    );
}

fn serde_string(text: &str) -> String {
    let mut out = String::from("\"");
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
