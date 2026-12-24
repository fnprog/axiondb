use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{
    AdminScopes, AdminTokenEntry, PgServer, PgServerConfig,
};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_admin_scopes_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: &str) -> String {
    let auth = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\n{auth}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
}

fn entry(token: &str, scopes: AdminScopes, label: &str) -> AdminTokenEntry {
    AdminTokenEntry::new(token, scopes).with_label(label)
}

#[test]
fn scoped_admin_tokens_enforce_routes_audit_and_metrics() {
    let dir = temp_dir("matrix");
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let env = OsEnv::new(dir.join("data")).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "scoped_db").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("legacy-secret-token")
        .with_admin_token_entry(entry("read-secret-token", AdminScopes::READ, "reader"))
        .with_admin_token_entry(entry("keys-secret-token", AdminScopes::KEYS, "keymanager"))
        .with_admin_token_entry(entry("ops-secret-token", AdminScopes::OPS, "operator"))
        .with_admin_token_entry(entry("backup-secret-token", AdminScopes::BACKUP, "backupbot"))
        .with_admin_token_entry(entry(
            "readkeys-secret-token",
            AdminScopes::READ | AdminScopes::KEYS,
            "readkey",
        ))
        .with_admin_token_scoped("full-secret-token", AdminScopes::FULL)
        .with_online_backup_repo(&repo);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let addr = admin.local_addr();

    // Public health and missing/wrong auth.
    let health = http(addr, "GET", "/health", None, "");
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
    for path in ["/metrics", "/keys", "/config", "/backups"] {
        let missing = http(addr, "GET", path, None, "");
        assert!(missing.starts_with("HTTP/1.1 401 Unauthorized"), "{path}: {missing}");
        assert!(missing.contains("{\"error\":\"unauthorized\"}"), "{missing}");
    }
    let wrong = http(addr, "GET", "/metrics", Some("wrong-secret-token"), "");
    assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"), "{wrong}");
    let wrong_scheme = http(addr, "GET", "/metrics", Some("read-secret-token"), "");
    assert!(wrong_scheme.starts_with("HTTP/1.1 200 OK"), "{wrong_scheme}");

    // Read scope: every GET admin route works, every mutation is 403.
    for path in [
        "/metrics",
        "/metrics/prometheus",
        "/config",
        "/audit",
        "/keys",
        "/quotas",
        "/qos",
        "/backups",
        "/backups/jobs",
    ] {
        let resp = http(addr, "GET", path, Some("read-secret-token"), "");
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{path}: {resp}");
    }
    for (method, path, body) in [
        ("POST", "/keys", r#"{"user":"x","role":"read_only"}"#),
        ("POST", "/keys/missing/revoke", ""),
        ("POST", "/quotas/reset", ""),
        ("POST", "/quotas/writer/reset", ""),
        ("POST", "/qos/cancel-all", ""),
        ("POST", "/qos/cancel/1", ""),
        ("POST", "/qos/clear/1", ""),
        ("POST", "/backups", ""),
        ("POST", "/backups/jobs/1/cancel", ""),
    ] {
        let resp = http(addr, method, path, Some("read-secret-token"), body);
        assert!(resp.starts_with("HTTP/1.1 403 Forbidden"), "{method} {path}: {resp}");
        assert!(resp.contains("{\"error\":\"forbidden\"}"), "{resp}");
    }

    // Keys scope can mint/revoke keys but cannot read or touch other areas.
    for path in ["/keys", "/metrics", "/backups"] {
        let resp = http(addr, "GET", path, Some("keys-secret-token"), "");
        assert!(resp.starts_with("HTTP/1.1 403 Forbidden"), "{path}: {resp}");
    }
    let created = http(
        addr,
        "POST",
        "/keys",
        Some("keys-secret-token"),
        r#"{"user":"svc","role":"read_only","id":"keyed"}"#,
    );
    assert!(created.starts_with("HTTP/1.1 201 Created"), "{created}");
    let revoked = http(
        addr,
        "POST",
        "/keys/keyed/revoke",
        Some("keys-secret-token"),
        "",
    );
    assert!(revoked.starts_with("HTTP/1.1 200 OK"), "{revoked}");
    let denied_reset = http(addr, "POST", "/quotas/reset", Some("keys-secret-token"), "");
    assert!(denied_reset.starts_with("HTTP/1.1 403 Forbidden"), "{denied_reset}");
    let denied_backup = http(addr, "POST", "/backups", Some("keys-secret-token"), "");
    assert!(denied_backup.starts_with("HTTP/1.1 403 Forbidden"), "{denied_backup}");

    // Ops scope can reset quotas/cancel QoS, including 404s when allowed.
    let denied = http(addr, "GET", "/metrics", Some("ops-secret-token"), "");
    assert!(denied.starts_with("HTTP/1.1 403 Forbidden"), "{denied}");
    for (path, expected) in [
        ("/quotas/reset", "HTTP/1.1 200 OK"),
        ("/quotas/writer/reset", "HTTP/1.1 200 OK"),
        ("/qos/cancel-all", "HTTP/1.1 200 OK"),
        ("/qos/cancel/42", "HTTP/1.1 404 Not Found"),
        ("/qos/clear/42", "HTTP/1.1 404 Not Found"),
    ] {
        let resp = http(addr, "POST", path, Some("ops-secret-token"), "");
        assert!(resp.starts_with(expected), "{path}: {resp}");
    }
    let ops_keys = http(
        addr,
        "POST",
        "/keys",
        Some("ops-secret-token"),
        r#"{"user":"x","role":"read_only"}"#,
    );
    assert!(ops_keys.starts_with("HTTP/1.1 403 Forbidden"), "{ops_keys}");

    // Backup scope can create/cancel backups but not read listings or other areas.
    for path in ["/backups", "/backups/jobs", "/metrics"] {
        let resp = http(addr, "GET", path, Some("backup-secret-token"), "");
        assert!(resp.starts_with("HTTP/1.1 403 Forbidden"), "{path}: {resp}");
    }
    let backup = http(addr, "POST", "/backups", Some("backup-secret-token"), "");
    assert!(backup.starts_with("HTTP/1.1 201 Created"), "{backup}");
    let missing_job = http(
        addr,
        "POST",
        "/backups/jobs/999/cancel",
        Some("backup-secret-token"),
        "",
    );
    assert!(missing_job.starts_with("HTTP/1.1 404 Not Found"), "{missing_job}");
    let backup_keys = http(
        addr,
        "POST",
        "/keys",
        Some("backup-secret-token"),
        r#"{"user":"x","role":"read_only"}"#,
    );
    assert!(backup_keys.starts_with("HTTP/1.1 403 Forbidden"), "{backup_keys}");

    // Combined scopes are additive.
    let combined_read = http(addr, "GET", "/keys", Some("readkeys-secret-token"), "");
    assert!(combined_read.starts_with("HTTP/1.1 200 OK"), "{combined_read}");
    let combined_create = http(
        addr,
        "POST",
        "/keys",
        Some("readkeys-secret-token"),
        r#"{"user":"svc2","role":"read_only","id":"combined"}"#,
    );
    assert!(combined_create.starts_with("HTTP/1.1 201 Created"), "{combined_create}");
    let combined_backup = http(addr, "POST", "/backups", Some("readkeys-secret-token"), "");
    assert!(combined_backup.starts_with("HTTP/1.1 403 Forbidden"), "{combined_backup}");

    // Full/admin scope and legacy full token work across all families.
    for token in ["full-secret-token", "legacy-secret-token"] {
        let metrics = http(addr, "GET", "/metrics", Some(token), "");
        assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{token}: {metrics}");
        let created = http(
            addr,
            "POST",
            "/keys",
            Some(token),
            r#"{"user":"svc3","role":"read_only"}"#,
        );
        assert!(created.starts_with("HTTP/1.1 201 Created"), "{token}: {created}");
        let reset = http(addr, "POST", "/quotas/reset", Some(token), "");
        assert!(reset.starts_with("HTTP/1.1 200 OK"), "{token}: {reset}");
        let backup = http(addr, "POST", "/backups", Some(token), "");
        assert!(backup.starts_with("HTTP/1.1 201 Created"), "{token}: {backup}");
        let backups = http(addr, "GET", "/backups", Some(token), "");
        assert!(backups.starts_with("HTTP/1.1 200 OK"), "{token}: {backups}");
    }

    // Audit records actor labels (never token values), successes and denials.
    let audit = http(addr, "GET", "/audit", Some("read-secret-token"), "");
    assert!(audit.starts_with("HTTP/1.1 200 OK"), "{audit}");
    assert!(audit.contains("\"user\":\"admin:reader\""), "{audit}");
    assert!(audit.contains("\"user\":\"admin:keymanager\""), "{audit}");
    assert!(audit.contains("\"user\":\"admin:operator\""), "{audit}");
    assert!(audit.contains("\"user\":\"admin:backupbot\""), "{audit}");
    assert!(audit.contains("\"user\":\"admin:legacy\""), "{audit}");
    assert!(audit.contains("created API key id=keyed"), "{audit}");
    assert!(audit.contains("revoked API key id=keyed"), "{audit}");
    assert!(audit.contains("reset all quotas"), "{audit}");
    assert!(audit.contains("forbidden: requires admin scope"), "{audit}");
    for secret in [
        "legacy-secret-token",
        "read-secret-token",
        "keys-secret-token",
        "ops-secret-token",
        "backup-secret-token",
        "readkeys-secret-token",
        "full-secret-token",
    ] {
        assert!(!audit.contains(secret), "audit leaked token {secret}: {audit}");
    }

    // Admin request metrics are labeled by normalized route and status code.
    let metrics = server.metrics();
    assert_eq!(
        metrics.get(
            "pgwire_admin_requests_total",
            &[("route", "GET /health"), ("status", "200")]
        ),
        1,
        "{}",
        metrics.to_json()
    );
    assert!(metrics.get(
        "pgwire_admin_requests_total",
        &[("route", "GET /metrics"), ("status", "401")]
    ) >= 1);
    assert!(metrics.get(
        "pgwire_admin_requests_total",
        &[("route", "POST /keys"), ("status", "403")]
    ) >= 1);
    assert!(metrics.get(
        "pgwire_admin_requests_total",
        &[("route", "POST /keys"), ("status", "201")]
    ) >= 1);
    assert!(metrics.get(
        "pgwire_admin_requests_total",
        &[("route", "POST /quotas/{subject}/reset"), ("status", "200")]
    ) >= 1);
    assert!(metrics.get(
        "pgwire_admin_requests_total",
        &[("route", "POST /qos/cancel-all"), ("status", "403")]
    ) >= 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reload_swaps_scoped_admin_tokens_and_rejects_invalid_entries() {
    let dir = temp_dir("reload");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "reload_scoped").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("tok1")
        .with_admin_token_entry(entry("read1", AdminScopes::READ, "r1"));
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let addr = admin.local_addr();

    assert!(http(addr, "GET", "/metrics", Some("tok1"), "").starts_with("HTTP/1.1 200 OK"));
    assert!(http(addr, "GET", "/metrics", Some("read1"), "").starts_with("HTTP/1.1 200 OK"));
    assert!(http(addr, "POST", "/quotas/reset", Some("read1"), "")
        .starts_with("HTTP/1.1 403 Forbidden"));

    let mut next = PgServerConfig::default();
    next = next.with_admin_token_entry(entry("read2", AdminScopes::READ, "r2"));
    next = next.with_admin_token_entry(entry("keys2", AdminScopes::KEYS, "k2"));
    server.reload_config(next).unwrap();

    assert!(http(addr, "GET", "/metrics", Some("tok1"), "").starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(http(addr, "GET", "/metrics", Some("read1"), "").starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(http(addr, "GET", "/metrics", Some("read2"), "").starts_with("HTTP/1.1 200 OK"));
    let created = http(
        addr,
        "POST",
        "/keys",
        Some("keys2"),
        r#"{"user":"svc","role":"read_only","id":"afterreload"}"#,
    );
    assert!(created.starts_with("HTTP/1.1 201 Created"), "{created}");
    let denied = http(addr, "GET", "/metrics", Some("keys2"), "");
    assert!(denied.starts_with("HTTP/1.1 403 Forbidden"), "{denied}");
    let audit = http(addr, "GET", "/audit", Some("read2"), "");
    assert!(audit.contains("\"user\":\"admin:k2\""), "{audit}");
    assert!(!audit.contains("read-secure-token"), "{audit}");

    // Invalid scoped entries fail closed before swapping active tokens.
    let mut empty_scopes = PgServerConfig::default();
    empty_scopes.admin_tokens.push(entry("bad", AdminScopes::EMPTY, "bad"));
    let err = server.reload_config(empty_scopes).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    let mut duplicate = PgServerConfig::default();
    duplicate.admin_tokens.push(entry("duplicate-secret-value", AdminScopes::READ, "a"));
    duplicate.admin_tokens.push(entry("duplicate-secret-value", AdminScopes::KEYS, "b"));
    let err = server.reload_config(duplicate).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("duplicate"), "{err}");
    assert!(
        !err.to_string().contains("duplicate-secret-value"),
        "error leaked token: {err}"
    );
    assert!(http(addr, "GET", "/metrics", Some("read2"), "").starts_with("HTTP/1.1 200 OK"));

    let _ = std::fs::remove_dir_all(&dir);
}
