use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_sql_http::json::parse_json;
use axion_sql_http::{SqlHttpConfig, SqlHttpServer};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_sql_http_client_{}_{}_{}",
            label,
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct TestServer {
    _dir: TempDir,
    _server: SqlHttpServer,
    addr: String,
}

fn start_server(label: &str, config: SqlHttpConfig, setup_sql: &str) -> TestServer {
    let dir = TempDir::new(label);
    let env = OsEnv::new(dir.0.clone()).expect("open OsEnv");
    let mut engine = TableEngine::open_owned(env, "sql_http_client_test").expect("open engine");
    engine.execute_sql(setup_sql).expect("setup SQL");
    let server = SqlHttpServer::bind("127.0.0.1:0", engine, config).expect("bind server");
    let addr = server.local_addr().to_string();
    TestServer {
        _dir: dir,
        _server: server,
        addr,
    }
}

fn run_client(addr: &str, extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_axion-sql-client"))
        .arg("--addr")
        .arg(addr)
        .args(extra)
        .output()
        .expect("run axion-sql-client")
}

#[test]
fn cli_client_common_flows_json_params_arrow_and_errors() {
    let server = start_server(
        "cli",
        SqlHttpConfig::default(),
        "CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT NOT NULL, balance INT NOT NULL);",
    );
    let addr = server.addr.as_str();

    let out = run_client(addr, &["INSERT INTO accounts VALUES (1, 'alice', 100)"]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(body.contains("\"ok\":true"), "{body}");
    assert!(body.contains("INSERT 0 1"), "{body}");

    let out = run_client(
        addr,
        &[
            "--params",
            r#"[2,"bob",50]"#,
            "--sql",
            "INSERT INTO accounts VALUES ($1, $2, $3)",
        ],
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = run_client(
        addr,
        &[
            "--params",
            r#"[1]"#,
            "--max-rows",
            "5",
            "SELECT owner, balance FROM accounts WHERE id = $1",
        ],
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json = parse_json(String::from_utf8(out.stdout).unwrap().trim()).unwrap();
    let fields = json.as_object().unwrap();
    let results = fields
        .iter()
        .find(|(key, _)| key == "results")
        .unwrap()
        .1
        .as_array()
        .unwrap();
    let rows = results[0]
        .as_object()
        .unwrap()
        .iter()
        .find(|(key, _)| key == "rows")
        .unwrap()
        .1
        .as_array()
        .unwrap();
    assert_eq!(rows[0].as_array().unwrap()[0].as_str(), Some("alice"));

    // Arrow mode writes raw IPC stream bytes to stdout.
    let out = run_client(
        addr,
        &["--arrow", "SELECT id, owner FROM accounts ORDER BY id"],
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(&out.stdout[0..4], &[0xFF, 0xFF, 0xFF, 0xFF]);
    assert!(out.stdout.len() > 16);
    assert_eq!(
        &out.stdout[out.stdout.len() - 8..],
        &[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]
    );

    // SQL errors return non-zero with the JSON error body on stderr.
    let out = run_client(addr, &["SELECT id FROM missing_table"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("HTTP 400"), "{stderr}");
    assert!(stderr.contains("42P01"), "{stderr}");

    // Auth headers pass through to protected endpoints.
    let auth_server = start_server(
        "cli_auth",
        SqlHttpConfig {
            auth_token: Some("cli-token".into()),
            ..SqlHttpConfig::default()
        },
        "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (7);",
    );
    let out = run_client(&auth_server.addr, &["SELECT id FROM t"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("401"));
    let out = run_client(
        &auth_server.addr,
        &["--token", "cli-token", "SELECT id FROM t"],
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = String::from_utf8(out.stdout).unwrap();
    assert!(body.contains("\"ok\":true"), "{body}");
    assert!(body.contains("[7]"), "{body}");
}
