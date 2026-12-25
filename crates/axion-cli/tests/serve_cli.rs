use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_pgwire::PgClient;
use axion_schema::{QueryResult, TableEngine, Value};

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

fn write_secret(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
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
        "--profile",
        "--sql-http-addr",
        "--sql-http-token",
        "--sql-http-token-file",
        "--sql-http-token-env",
        "--sql-http-read-only",
        "--sql-http-max-request-bytes",
        "--sql-http-max-sql-bytes",
        "--sql-http-max-result-rows",
        "--sql-http-max-response-bytes",
        "--sql-http-max-statements",
        "--cluster-http-addr",
        "--cluster-shard-count",
        "--cluster-data-dir",
        "--cluster-shard-dir",
        "--cluster-coordinator-dir",
        "--sync-addr",
        "--sync-data-dir",
        "--sync-static-root",
        "--state-flush-interval-ms",
        "--admin-token-file",
        "--admin-token-env",
        "--admin-tokens-file",
        "--admin-readonly-token",
        "--admin-tls-cert",
        "--admin-tls-key",
        "--tls-cert",
        "--tls-key",
        "--require-tls",
        "--user-file",
        "--jwt-hs256-secret",
        "--jwks-file",
        "--oidc-discovery-url",
        "--oidc-tls-ca-file",
        "--oidc-system-roots",
        "--oidc-http-proxy",
        "--oidc-https-proxy",
        "--oidc-background-refresh-secs",
        "--ldap-url",
        "--ldap-base-dn",
        "--ldap-tls-mode",
        "--ldap-tls-ca-file",
        "--ldap-tls-system-roots",
        "--ldap-tls-client-cert",
        "--ldap-tls-client-key",
        "--ldap-tls-server-name",
        "--ldap-connect-timeout-secs",
        "--ldap-io-timeout-secs",
        "--ldap-bind-dn-template",
        "--ldap-search-bind-dn",
        "--ldap-search-bind-password",
        "--ldap-user-search-base",
        "--ldap-user-search-filter",
        "--ldap-user-groups-attribute",
        "--ldap-group-search-base",
        "--ldap-group-search-filter",
        "--ldap-group-attribute",
        "--ldap-group-role",
        "--ldap-group-tenant",
        "--ldap-tenant-attribute",
        "--ldap-page-size",
        "--ldap-max-search-entries",
        "--ldap-max-search-pages",
        "--ldap-follow-referrals",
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
        "--online-backup-repo",
        "--online-backup-prefix",
        "--online-backup-incremental",
        "--online-backup-async",
        "--online-backup-max-jobs",
        "--online-backup-key-file",
        "--online-backup-key-env",
        "--allow-insecure",
        "--ha-role",
        "--ha-node-id",
        "--ha-listen",
        "--ha-peer",
        "--ha-primary-addr",
        "--ha-sync-replicas",
        "--ha-promote",
        "--ha-force-promote",
        "--ha-quorum-timeout-ms",
        "--ha-io-timeout-ms",
        "--ha-token",
        "--ha-token-file",
        "--ha-token-env",
        "--ha-key-file",
        "--ha-key-env",
        "--ha-tls-cert",
        "--ha-tls-key",
        "--ha-tls-ca",
        "--ha-tls-require",
        "--ha-tls-client-cert",
        "--ha-tls-client-key",
        "--ha-tls-server-name",
        "--ha-compact-after-entries",
        "--ha-compact-after-bytes",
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
fn profile_and_sql_http_validation_fail_closed_before_bind() {
    let dir = TempDir::new("profile_invalid");
    for (extra, needle) in [
        (r#""profile":"server,ha""#, "requires complete HA configuration"),
        (r#""profile":"cluster""#, "requires complete HA configuration"),
        (r#""profile":"embedded""#, "requires the `server` capability"),
        (r#""profile":"server,nope""#, "invalid serve profile"),
        (r#""sql_http_addr":"0.0.0.0:0""#, "non-loopback sql_http_addr"),
        (r#""sql_http_token":"tok""#, "sql_http_addr is required"),
        (
            r#""sql_http_addr":"127.0.0.1:0","sql_http_max_result_rows":0"#,
            "must be > 0",
        ),
        (
            r#""sql_http_addr":"127.0.0.1:0","sql_http_token":"a","sql_http_token_env":"AXION_TEST_TOKEN""#,
            "specify only one",
        ),
        (r#""sync_addr":"127.0.0.1:0""#, "requires the `sync` capability"),
        (
            r#""profile":"server,sync","sync_addr":"0.0.0.0:8788""#,
            "non-loopback sync_addr",
        ),
        (
            r#""profile":"server,sync","sync_data_dir":"/tmp/sync-only-dir""#,
            "sync_addr is required",
        ),
    ] {
        let data_dir = dir.path().join(format!(
            "data_{}",
            needle.replace([' ', '`', '>', '='], "_")
        ));
        let config = write_config(
            &dir,
            &format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,{extra}}}"#,
                serde_string(data_dir.to_str().unwrap())
            ),
        );
        let output = axion()
            .arg("serve")
            .arg("--config")
            .arg(&config)
            .output()
            .unwrap();
        assert!(!output.status.success(), "expected failure for {extra}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(needle), "extra={extra} stderr={stderr}");
        assert!(!data_dir.exists(), "data dir created for invalid config {extra}");
    }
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
    write_secret(&key_file, "22".repeat(32));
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
fn sighup_reloads_user_file_preserves_existing_sessions_and_rejects_invalid_config() {
    use std::os::unix::fs::PermissionsExt;
    use std::thread;
    use std::time::Duration;

    let dir = TempDir::new("sighup");
    let data_dir = dir.path().join("data");
    let user_file = dir.path().join("users.txt");
    fs::write(&user_file, "alice:read_only:oldpw\n").unwrap();
    fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"user_file":{}}}"#,
            serde_string(data_dir.to_str().unwrap()),
            serde_string(user_file.to_str().unwrap())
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
    let pg_addr = line
        .split("listening on ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();

    let mut existing = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        false,
    )
    .unwrap();
    assert!(existing.query("SELECT 1;").unwrap().error.is_none());

    // Atomically replace the user file and signal SIGHUP.
    let new_users = dir.path().join("users.new");
    fs::write(&new_users, "alice:read_only:newpw\n").unwrap();
    fs::set_permissions(&new_users, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(&new_users, &user_file).unwrap();
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGHUP");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reloaded = loop {
        match PgClient::connect_with_password(
            TcpStream::connect(&pg_addr).unwrap(),
            "alice",
            "axiondb",
            Some("newpw"),
            false,
        ) {
            Ok(client) => break client,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(err) => panic!("SIGHUP reload not applied: {err}"),
        }
    };
    assert!(reloaded.query("SELECT 1;").unwrap().error.is_none());

    let old_password = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        false,
    );
    assert!(old_password.is_err(), "old password still accepted after SIGHUP reload");
    // The connection established before the reload remains usable.
    assert!(existing.query("SELECT 1;").unwrap().error.is_none());
    reloaded.close().unwrap();
    existing.close().unwrap();

    // Invalid config file logs an error and keeps the previous config active.
    fs::write(&config, b"{ not valid json").unwrap();
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send second SIGHUP");
    thread::sleep(Duration::from_millis(250));
    assert!(
        child.try_wait().unwrap().is_none(),
        "server exited on invalid reload config"
    );
    let mut after_invalid = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("newpw"),
        false,
    )
    .unwrap();
    assert!(after_invalid.query("SELECT 1;").unwrap().error.is_none());
    after_invalid.close().unwrap();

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
        thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    assert!(exit_status.success(), "status={exit_status:?} stderr={stderr}");
    assert!(stderr.contains("reloaded configuration"), "{stderr}");
    assert!(stderr.contains("keeping previous configuration"), "{stderr}");
}

#[cfg(unix)]
#[test]
fn sighup_reloads_scoped_admin_tokens_from_config_and_file() {
    use std::thread;
    use std::time::Duration;

    let dir = TempDir::new("sighup_admin_tokens");
    let data_dir = dir.path().join("data");
    let tokens_file = dir.path().join("admin_tokens.json");
    write_secret(
        &tokens_file,
        r#"[{"token":"ops-old","scopes":["ops"],"label":"operator"}]"#,
    );
    let config_path = dir.path().join("serve.json");
    let config_body = format!(
        r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"admin_addr":"127.0.0.1:0","admin_tokens":[{{"token":"read-old","scopes":["read"],"label":"reader"}}],"admin_tokens_file":{}}}"#,
        serde_string(data_dir.to_str().unwrap()),
        serde_string(tokens_file.to_str().unwrap())
    );
    fs::write(&config_path, &config_body).unwrap();
    let mut child = axion()
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .env("AXION_ADMIN_TEST_TOKEN", "unused")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut pg_line = String::new();
    stdout.read_line(&mut pg_line).unwrap();
    assert!(
        pg_line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {pg_line:?}"
    );
    let mut admin_line = String::new();
    stdout.read_line(&mut admin_line).unwrap();
    let admin_addr = admin_line
        .trim()
        .strip_prefix("AxionDB admin HTTP listening on ")
        .unwrap_or_else(|| panic!("unexpected admin line: {admin_line:?}"))
        .to_string();

    let get = |token: &str| {
        tcp_http(
            &admin_addr,
            &format!(
                "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\r\n"
            ),
        )
    };
    let reset = |token: &str| {
        tcp_http(
            &admin_addr,
            &format!(
                "POST /quotas/reset HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\nContent-Length: 0\r\n\r\n"
            ),
        )
    };

    assert!(get("read-old").starts_with("HTTP/1.1 200 OK"));
    assert!(get("ops-old").starts_with("HTTP/1.1 403 Forbidden"));
    assert!(reset("ops-old").starts_with("HTTP/1.1 200 OK"));
    assert!(reset("read-old").starts_with("HTTP/1.1 403 Forbidden"));

    let new_config = format!(
        r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"admin_addr":"127.0.0.1:0","admin_tokens":[{{"token":"read-new","scopes":["read"],"label":"reader"}}],"admin_tokens_file":{}}}"#,
        serde_string(data_dir.to_str().unwrap()),
        serde_string(tokens_file.to_str().unwrap())
    );
    fs::write(&config_path, new_config).unwrap();
    write_secret(
        &tokens_file,
        r#"[{"token":"ops-new","scopes":["ops"],"label":"operator"}]"#,
    );
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGHUP");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if get("read-new").starts_with("HTTP/1.1 200 OK") {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("SIGHUP did not reload scoped admin tokens");
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(get("read-old").starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(get("ops-old").starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(get("read-new").starts_with("HTTP/1.1 200 OK"));
    assert!(reset("ops-new").starts_with("HTTP/1.1 200 OK"));
    assert!(reset("read-new").starts_with("HTTP/1.1 403 Forbidden"));

    let audit = tcp_http(
        &admin_addr,
        "GET /audit HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer read-new\r\n\r\n",
    );
    assert!(audit.starts_with("HTTP/1.1 200 OK"), "{audit}");
    assert!(audit.contains("\"user\":\"admin:operator\""), "{audit}");
    assert!(audit.contains("forbidden: requires admin scope"), "{audit}");
    for secret in ["read-old", "read-new", "ops-old", "ops-new"] {
        assert!(!audit.contains(secret), "audit leaked token {secret}: {audit}");
    }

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
        thread::sleep(Duration::from_millis(20));
    }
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

#[cfg(unix)]
#[test]
fn online_backup_endpoint_works_while_serve_holds_data_lock() {
    let dir = TempDir::new("online");
    let data_dir = dir.path().join("data");
    let repo_dir = dir.path().join("repo");
    let restore_dir = dir.path().join("restore");
    let jobs_file = dir.path().join("state/online_backup_jobs.json");
    let config_text = format!(
        concat!(
            r#"{{"addr":"127.0.0.1:0","admin_addr":"127.0.0.1:0","admin_token":"tok","#,
            r#""data_dir":{},"maintenance_interval_ms":0,"online_backup_repo":{},"#,
            r#""online_backup_prefix":"axion","online_backup_incremental":true,"#,
            r#""online_backup_jobs_file":{}}}"#
        ),
        serde_string(data_dir.to_str().unwrap()),
        serde_string(repo_dir.to_str().unwrap()),
        serde_string(jobs_file.to_str().unwrap())
    );
    let config = write_config(&dir, &config_text);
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
    let pg_addr = line
        .split("listening on ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();
    line.clear();
    stdout.read_line(&mut line).unwrap();
    assert!(
        line.starts_with("AxionDB admin HTTP listening on "),
        "unexpected admin startup line: {line:?}"
    );
    let admin_addr = line
        .trim()
        .strip_prefix("AxionDB admin HTTP listening on ")
        .unwrap()
        .to_string();
    assert!(
        data_dir.join(".axion.lock").exists(),
        "serve did not hold .axion.lock"
    );
    assert!(
        jobs_file.exists(),
        "serve did not initialize configured job history file"
    );

    let mut client = PgClient::connect(
        TcpStream::connect(&pg_addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    client
        .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    client
        .query("INSERT INTO items VALUES (1, 'online');")
        .unwrap();

    let post = tcp_http(
        &admin_addr,
        "POST /backups HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(post.starts_with("HTTP/1.1 201 Created"), "{post}");
    assert!(post.contains("\"backup_id\":1"), "{post}");
    assert!(post.contains("\"kind\":\"full\""), "{post}");
    let get = tcp_http(
        &admin_addr,
        "GET /backups HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\n\r\n",
    );
    assert!(get.starts_with("HTTP/1.1 200 OK"), "{get}");
    assert!(get.contains("\"backup_id\":1"), "{get}");

    client
        .query("INSERT INTO items VALUES (2, 'incremental');")
        .unwrap();
    let post2 = tcp_http(
        &admin_addr,
        "POST /backups HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(post2.starts_with("HTTP/1.1 201 Created"), "{post2}");
    assert!(post2.contains("\"backup_id\":2"), "{post2}");
    assert!(post2.contains("\"kind\":\"incremental\""), "{post2}");
    client.close().unwrap();

    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success());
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

    // The online-created repository is compatible with offline list/verify/restore.
    let list = axion()
        .args(["backup", "list", "--repo", repo_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        list.status.success(),
        "offline list failed: {}",
        String::from_utf8_lossy(&list.stderr)
    );
    assert!(String::from_utf8_lossy(&list.stdout).contains("backup 2"));

    let verify = axion()
        .args(["backup", "verify", "--repo", repo_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        verify.status.success(),
        "offline verify failed: {}",
        String::from_utf8_lossy(&verify.stderr)
    );

    let restore = axion()
        .args([
            "restore",
            "--repo",
            repo_dir.to_str().unwrap(),
            "--data-dir",
            restore_dir.to_str().unwrap(),
            "--prefix",
            "axion",
        ])
        .output()
        .unwrap();
    assert!(
        restore.status.success(),
        "offline restore failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let mut env = OsEnv::new(restore_dir).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => {
            let ids: Vec<i64> = rows
                .into_iter()
                .map(|mut row| match row.remove(0) {
                    Value::Int(id) => id,
                    other => panic!("unexpected id {other:?}"),
                })
                .collect();
            assert_eq!(ids, vec![1, 2]);
        }
        _ => panic!("expected rows"),
    }
}

#[cfg(unix)]
#[test]
fn profile_and_sql_http_share_engine_and_sigterm_stops_both() {
    let dir = TempDir::new("profile_http");
    let data_dir = dir.path().join("data");
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"server,search","sql_http_addr":"127.0.0.1:0","sql_http_max_result_rows":50}}"#,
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
    let mut pg_line = String::new();
    stdout.read_line(&mut pg_line).unwrap();
    assert!(
        pg_line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {pg_line:?}"
    );
    let pg_addr = pg_line
        .split("listening on ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();
    let mut http_line = String::new();
    stdout.read_line(&mut http_line).unwrap();
    assert!(
        http_line.starts_with("AxionDB SQL HTTP listening on 127.0.0.1:"),
        "unexpected SQL HTTP line: {http_line:?}"
    );
    let http_addr = http_line
        .trim()
        .strip_prefix("AxionDB SQL HTTP listening on ")
        .unwrap()
        .to_string();

    let post_sql = |sql: &str| {
        let body = format!("{{\"sql\":{}}}", serde_string(sql));
        tcp_http(
            &http_addr,
            &format!(
                "POST /query HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
        )
    };

    let mut pg = PgClient::connect(
        TcpStream::connect(&pg_addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(pg
        .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(pg
        .query("INSERT INTO items VALUES (1, 'from-pg');")
        .unwrap()
        .error
        .is_none());
    let response = post_sql("SELECT name FROM items WHERE id = 1");
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("from-pg"), "{response}");
    let response = post_sql("INSERT INTO items VALUES (2, 'from-http')");
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    let out = pg
        .query("SELECT name FROM items WHERE id = 2;")
        .unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.rows, vec![vec![Some("from-http".to_string())]]);
    pg.close().unwrap();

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
}

fn ber_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    if content.len() < 0x80 {
        out.push(content.len() as u8);
    } else if content.len() <= 0xFF {
        out.push(0x81);
        out.push(content.len() as u8);
    } else {
        out.push(0x82);
        out.push((content.len() >> 8) as u8);
        out.push((content.len() & 0xFF) as u8);
    }
    out.extend_from_slice(content);
    out
}

fn ldap_parse_tlv<'a>(bytes: &'a [u8], pos: &mut usize) -> (u8, &'a [u8]) {
    let tag = bytes[*pos];
    *pos += 1;
    let first = bytes[*pos];
    *pos += 1;
    let len = if first & 0x80 == 0 {
        first as usize
    } else {
        let count = (first & 0x7F) as usize;
        let mut len = 0usize;
        for _ in 0..count {
            len = (len << 8) | bytes[*pos] as usize;
            *pos += 1;
        }
        len
    };
    let content = &bytes[*pos..*pos + len];
    *pos += len;
    (tag, content)
}

fn read_ldap(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag)?;
    if tag[0] != 0x30 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "not a SEQUENCE",
        ));
    }
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let len = if first[0] & 0x80 == 0 {
        first[0] as usize
    } else {
        let count = (first[0] & 0x7F) as usize;
        let mut len_bytes = vec![0u8; count];
        stream.read_exact(&mut len_bytes)?;
        len_bytes
            .iter()
            .fold(0usize, |acc, byte| (acc << 8) | *byte as usize)
    };
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok(body)
}

fn ldap_split_message(body: &[u8]) -> (Vec<u8>, u8, Vec<u8>) {
    let mut pos = 0usize;
    let (tag, id) = ldap_parse_tlv(body, &mut pos);
    assert_eq!(tag, 0x02);
    let (op_tag, op) = ldap_parse_tlv(body, &mut pos);
    (id.to_vec(), op_tag, op.to_vec())
}

fn ldap_result(message_id: &[u8], op_tag: u8, code: u8) -> Vec<u8> {
    let mut op = Vec::new();
    op.extend_from_slice(&ber_tlv(0x0A, &[code]));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    op.extend_from_slice(&ber_tlv(0x04, b""));
    let mut message = ber_tlv(0x02, message_id);
    message.extend_from_slice(&ber_tlv(op_tag, &op));
    ber_tlv(0x30, &message)
}

fn ldap_search_entry(message_id: &[u8], dn: &str, attrs: &[(&str, &str)]) -> Vec<u8> {
    let mut content = ber_tlv(0x04, dn.as_bytes());
    let mut attrs_body = Vec::new();
    for (name, value) in attrs {
        let mut partial = ber_tlv(0x04, name.as_bytes());
        let values = ber_tlv(0x31, &ber_tlv(0x04, value.as_bytes()));
        partial.extend_from_slice(&values);
        attrs_body.extend_from_slice(&ber_tlv(0x30, &partial));
    }
    content.extend_from_slice(&ber_tlv(0x30, &attrs_body));
    let mut message = ber_tlv(0x02, message_id);
    message.extend_from_slice(&ber_tlv(0x64, &content));
    ber_tlv(0x30, &message)
}

fn ldap_bind_request(content: &[u8]) -> (String, String) {
    let mut pos = 0usize;
    let (tag, _) = ldap_parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x02);
    let (tag, dn) = ldap_parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x04);
    let (tag, password) = ldap_parse_tlv(content, &mut pos);
    assert_eq!(tag, 0x80);
    (
        String::from_utf8_lossy(dn).into_owned(),
        String::from_utf8_lossy(password).into_owned(),
    )
}

#[cfg(unix)]
#[test]
fn sighup_reloads_ldap_config_and_credentials_and_require_auth_accepts_ldap() {
    let dir = TempDir::new("ldap_sighup");
    let data_dir = dir.path().join("data");
    let expected_service_password = Arc::new(Mutex::new("svc-1".to_string()));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let ldap_addr = listener.local_addr().unwrap();
    let mock_password = Arc::clone(&expected_service_password);
    thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else { return };
            let expected = Arc::clone(&mock_password);
            thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                loop {
                    let Ok(body) = read_ldap(&mut stream) else {
                        return;
                    };
                    let (message_id, op_tag, op) = ldap_split_message(&body);
                    match op_tag {
                        0x60 => {
                            let (dn, password) = ldap_bind_request(&op);
                            let ok = if dn == "cn=svc,dc=example,dc=org" {
                                password == *expected.lock().unwrap()
                            } else if dn == "uid=alice,ou=people,dc=example,dc=org" {
                                password == "secret"
                            } else {
                                dn.is_empty() && password.is_empty()
                            };
                            let response =
                                ldap_result(&message_id, 0x61, if ok { 0 } else { 49 });
                            if stream.write_all(&response).is_err() || stream.flush().is_err() {
                                return;
                            }
                        }
                        0x63 => {
                            let entry = ldap_search_entry(
                                &message_id,
                                "uid=alice,ou=people,dc=example,dc=org",
                                &[("memberOf", "editors"), ("uid", "alice")],
                            );
                            let done = ldap_result(&message_id, 0x65, 0);
                            if stream.write_all(&entry).is_err()
                                || stream.write_all(&done).is_err()
                                || stream.flush().is_err()
                            {
                                return;
                            }
                        }
                        0x42 => return,
                        _ => return,
                    }
                }
            });
        }
    });

    let config_body = |service_password: &str, role: &str| {
        format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"require_auth":true,"ldap_url":{},"ldap_base_dn":"dc=example,dc=org","ldap_search_bind_dn":"cn=svc,dc=example,dc=org","ldap_search_bind_password":{},"ldap_user_search_base":"ou=people,dc=example,dc=org","ldap_user_search_filter":"(uid={{user}})","ldap_user_groups_attribute":"memberOf","ldap_group_roles":{{"editors":{}}},"ldap_group_tenants":{{"editors":"acme"}}}}"#,
            serde_string(data_dir.to_str().unwrap()),
            serde_string(&format!("ldap://{ldap_addr}")),
            serde_string(service_password),
            serde_string(role),
        )
    };
    let config = write_config(&dir, &config_body("svc-1", "read_write"));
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
    let pg_addr = line
        .split("listening on ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();

    // require_auth accepted LDAP-only configuration and LDAP authenticates.
    let mut existing = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("secret"),
        false,
    )
    .unwrap();
    assert!(existing.query("SELECT 1;").unwrap().error.is_none());
    let ddl = existing.query("CREATE TABLE ldap_old (id INT PRIMARY KEY);").unwrap();
    assert_eq!(
        ddl.error.as_ref().map(|(code, _)| code.as_str()),
        Some("42501"),
        "read_write role must not run DDL: {:?}",
        ddl.error
    );
    let wrong = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("wrong"),
        false,
    );
    assert!(wrong.is_err(), "wrong LDAP password was accepted");

    // Change LDAP service-account credentials and group role, update config, SIGHUP.
    *expected_service_password.lock().unwrap() = "svc-2".to_string();
    let new_config = dir.path().join("serve.new.json");
    fs::write(&new_config, config_body("svc-2", "admin")).unwrap();
    fs::rename(&new_config, &config).unwrap();
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGHUP");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reloaded = loop {
        match PgClient::connect_with_password(
            TcpStream::connect(&pg_addr).unwrap(),
            "alice",
            "axiondb",
            Some("secret"),
            false,
        ) {
            Ok(mut client) => {
                let result = client
                    .query("CREATE TABLE ldap_reloaded (id INT PRIMARY KEY);")
                    .unwrap();
                if result.error.is_none() {
                    break client;
                }
                if Instant::now() >= deadline {
                    panic!("reloaded LDAP role not applied: {:?}", result.error);
                }
            }
            Err(_) if Instant::now() < deadline => {}
            Err(err) => panic!("LDAP reload did not accept new credentials: {err}"),
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert!(reloaded
        .query("SELECT 1;")
        .unwrap()
        .error
        .is_none());
    // The session established before SIGHUP keeps its old auth snapshot and stays usable.
    assert!(existing.query("SELECT 1;").unwrap().error.is_none());
    reloaded.close().unwrap();
    existing.close().unwrap();

    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGTERM");
    let exit_deadline = Instant::now() + Duration::from_secs(10);
    let exit_status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= exit_deadline {
            let _ = child.kill();
            panic!("server did not exit after SIGTERM");
        }
        thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    assert!(exit_status.success(), "status={exit_status:?} stderr={stderr}");
    assert!(stderr.contains("reloaded configuration"), "{stderr}");
}

fn tcp_http(addr: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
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


#[test]
fn encrypted_ha_primary_loopback_serve_smoke_writes_encrypted_ha_state() {
    let dir = TempDir::new("enc_ha_serve");
    let data_dir = dir.path().join("data");
    let data_key_file = dir.path().join("data.key");
    let ha_key_file = dir.path().join("ha.key");
    write_secret(&data_key_file, "55".repeat(32));
    write_secret(&ha_key_file, "66".repeat(32));
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"data_key_file":{},"ha_key_file":{},"maintenance_interval_ms":0,"ha_role":"primary","ha_node_id":"a","ha_listen":"127.0.0.1:0","ha_peers":["a=127.0.0.1:7000","b=127.0.0.1:7001"],"ha_token":"tok","ha_io_timeout_ms":200,"ha_quorum_timeout_ms":200}}"#,
            serde_string(data_dir.to_str().unwrap()),
            serde_string(data_key_file.to_str().unwrap()),
            serde_string(ha_key_file.to_str().unwrap()),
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
        panic!("encrypted HA serve failed before listening: status={:?} stderr={stderr}", output.status);
    }
    assert!(line.contains("storage: encrypted"), "line: {line}");
    assert!(line.contains("ha=primary"), "line: {line}");
    let state = fs::read(data_dir.join(".axion-ha-state")).expect("encrypted HA state file");
    assert!(state.len() >= 8 && state[..4] == *b"AXHE", "HA state not AXHE encrypted");
}

#[cfg(unix)]
#[test]
fn profile_server_sync_serves_sync_and_sigterm_stops_all_listeners() {
    let dir = TempDir::new("profile_sync");
    let data_dir = dir.path().join("data");
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"server,sync","sql_http_addr":"127.0.0.1:0","sync_addr":"127.0.0.1:0","shutdown_grace_ms":1000}}"#,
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
    let mut pg_line = String::new();
    stdout.read_line(&mut pg_line).unwrap();
    assert!(
        pg_line.starts_with("AxionDB PGWire v3 listening on 127.0.0.1:"),
        "unexpected startup line: {pg_line:?}"
    );
    let mut http_line = String::new();
    stdout.read_line(&mut http_line).unwrap();
    assert!(
        http_line.starts_with("AxionDB SQL HTTP listening on 127.0.0.1:"),
        "unexpected SQL HTTP line: {http_line:?}"
    );
    let http_addr = http_line
        .trim()
        .strip_prefix("AxionDB SQL HTTP listening on ")
        .unwrap()
        .to_string();
    let mut sync_line = String::new();
    stdout.read_line(&mut sync_line).unwrap();
    assert!(
        sync_line.starts_with("AxionDB sync HTTP listening on 127.0.0.1:"),
        "unexpected sync line: {sync_line:?}"
    );
    let sync_addr = sync_line
        .trim()
        .strip_prefix("AxionDB sync HTTP listening on ")
        .unwrap()
        .to_string();

    let health = tcp_http(&sync_addr, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
    assert!(health.contains("\"ok\":true"), "{health}");
    let sql_body = r#"{"sql":"CREATE TABLE smoke (id INT PRIMARY KEY, name TEXT)"}"#;
    let sql = tcp_http(
        &http_addr,
        &format!(
            "POST /query HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sql_body}",
            sql_body.len()
        ),
    );
    assert!(sql.starts_with("HTTP/1.1 200 OK"), "{sql}");
    assert!(sql.contains("\"ok\":true"), "{sql}");
    assert!(data_dir.join("sync").is_dir(), "sync data dir not created");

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
    for addr in [&http_addr, &sync_addr] {
        assert!(
            TcpStream::connect(addr.as_str()).is_err(),
            "listener {addr} still open after SIGTERM"
        );
    }
}

#[test]
fn serve_profile_server_graph_routes_graph_sql_and_persists_sidecar() {
    let dir = TempDir::new("graphserve");
    let data_dir = dir.path().join("data");
    let mut child = axion()
        .args([
            "serve",
            "--profile",
            "server,graph",
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--maintenance-interval-ms",
            "0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    let read = stdout.read_line(&mut line);
    if read.is_err() || line.is_empty() {
        let _ = child.kill();
        let output = child.wait_with_output().unwrap();
        panic!(
            "graph serve failed before listening: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let addr: std::net::SocketAddr = line
        .split_whitespace()
        .nth(5)
        .expect("address token")
        .parse()
        .expect("socket addr");
    let mut pg = PgClient::connect(
        TcpStream::connect(addr).expect("connect graph serve"),
        "axion",
        "axion",
        false,
    )
    .expect("pg connect");
    let created = pg
        .query("CREATE NODE 1 :Person {name: 'Alice'}")
        .unwrap();
    assert!(created.error.is_none(), "{:?}", created.error);
    let found = pg
        .query("MATCH (p:Person) RETURN p.name AS n")
        .unwrap();
    assert!(found.error.is_none(), "{:?}", found.error);
    assert_eq!(found.rows, vec![vec![Some("Alice".to_string())]]);
    drop(pg);
    let _ = child.kill();
    let _ = child.wait();
    assert!(data_dir.join("graph.snap").exists());

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--sql",
            "MATCH (p:Person) RETURN p.name AS n",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("\"Alice\""), "{stdout}");
}
