use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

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
