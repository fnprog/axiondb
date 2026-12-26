use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use axion_pgwire::{load_client_tls_config, PgClient};

fn axion() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axion"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cli_sharded_it_{}_{}",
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

fn json_string(text: &str) -> String {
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

fn spawn_serve(config: &Path, tag: &str) -> (Child, BufReader<std::process::ChildStdout>, String) {
    let mut child = axion()
        .arg("serve")
        .arg("--config")
        .arg(config)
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
            "sharded serve {tag} failed before listening: read={read:?} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(
        line.starts_with("AxionDB sharded SQL HTTP listening on 127.0.0.1:"),
        "unexpected startup line: {line:?}"
    );
    let addr = line
        .split_once("listening on ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap()
        .to_string();
    (child, stdout, addr)
}

fn http(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect sharded SQL HTTP");
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !body.is_empty() {
        request.push_str("Content-Type: application/json\r\n");
        request.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let text = String::from_utf8(response).expect("UTF-8 HTTP response");
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP response split");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status");
    (status, body.to_string())
}

fn post_query(addr: &str, token: Option<&str>, body: &str) -> (u16, String) {
    http(addr, "POST", "/query", token, body)
}

#[cfg(unix)]
fn stop_gracefully(child: &mut Child) {
    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "failed to send SIGTERM");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "sharded serve exited with {status:?}");
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("sharded serve did not exit after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
#[test]
fn sharded_cluster_serve_auth_limits_shutdown_and_restart_persistence() {
    let dir = TempDir::new("e2e");
    let data_dir = dir.path().join("data");
    let base_json = format!(
        r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":2,"sql_http_token":"shard-token","sql_http_max_result_rows":50,"shutdown_grace_ms":1000{}}}"#,
        json_string(data_dir.to_str().unwrap()),
        "{extra}"
    );
    let config = write_config(&dir, &base_json.replace("{extra}", ""));
    let (mut child, _stdout, addr) = spawn_serve(&config, "rw");
    assert!(data_dir.join("cluster/shard-0").is_dir());
    assert!(data_dir.join("cluster/shard-1").is_dir());
    assert!(data_dir.join("cluster/coordinator").is_dir());

    let (status, body) = http(&addr, "GET", "/health", None, "");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ok\":true"), "{body}");
    let (status, _) = post_query(&addr, None, r#"{"sql":"SELECT COUNT(*) FROM items"}"#);
    assert_eq!(status, 401);
    let (status, body) = http(&addr, "GET", "/metadata", Some("shard-token"), "");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"sharded\":true"), "{body}");
    assert!(body.contains("\"shards\":2"), "{body}");
    assert!(body.contains("\"routing_version\":1"), "{body}");
    assert!(body.contains("\"auth_required\":true"), "{body}");

    let token = Some("shard-token");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    for id in 1..=20_i64 {
        let sql = format!(
            "INSERT INTO items VALUES ({id}, 'item-{id}', {})",
            id * 10
        );
        let body = format!("{{\"sql\":{}}}", json_string(&sql));
        let (status, response) = post_query(&addr, token, &body);
        assert_eq!(status, 200, "insert {id}: {response}");
    }
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT COUNT(*) FROM items"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("20"), "{body}");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT name FROM items WHERE id = 7"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("item-7"), "{body}");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT id, name FROM items ORDER BY id LIMIT 3 OFFSET 4"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("item-5"), "{body}");
    assert!(!body.contains("item-4"), "{body}");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT SUM(qty), AVG(qty) FROM items"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("2100"), "{body}");
    // Per-request max_rows truncation.
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT id FROM items ORDER BY id","max_rows":2}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"row_count\":2"), "{body}");
    assert!(body.contains("\"truncated\":true"), "{body}");
    // Unsupported sharded SQL fails closed with a clear 400 error.
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT * FROM items JOIN items AS b ON items.id = b.id"}"#,
    );
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("\"ok\":false"), "{body}");
    assert!(body.to_lowercase().contains("unsupported"), "{body}");
    // Positional params are explicitly unsupported.
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT id FROM items WHERE id = $1","params":[1]}"#,
    );
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("params"), "{body}");
    let (status, body) = http(&addr, "GET", "/tables", token, "");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"items\""), "{body}");
    assert!(!body.contains("__axion_sql_"), "{body}");

    stop_gracefully(&mut child);
    assert!(TcpStream::connect(addr.as_str()).is_err());

    // Restart from the same data directories in read-only mode: rows persist and
    // write statements are denied with SQLSTATE 42501.
    let readonly_config = write_config(
        &dir,
        &base_json.replace("{extra}", r#","sql_http_read_only":true"#),
    );
    let (mut child, _stdout, addr) = spawn_serve(&readonly_config, "ro");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"SELECT name FROM items WHERE id = 7"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("item-7"), "{body}");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"INSERT INTO items VALUES (99, 'no', 1)"}"#,
    );
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("\"sqlstate\":\"42501\""), "{body}");
    stop_gracefully(&mut child);
}

#[test]
fn sharded_cluster_config_fails_closed_before_bind_or_data_dir_creation() {
    let dir = TempDir::new("invalid");
    let cases: Vec<(&str, &str)> = vec![
        (
            r#""profile":"server","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":2"#,
            "require the `cluster` capability",
        ),
        (
            r#""profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":0"#,
            "cluster_shard_count must be > 0",
        ),
        (
            r#""profile":"cluster","cluster_shard_count":2"#,
            "cluster_http_addr is required",
        ),
        (
            r#""profile":"cluster","cluster_http_addr":"0.0.0.0:8787","cluster_shard_count":2"#,
            "non-loopback cluster_http_addr",
        ),
        (
            r#""profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":2,"sql_http_addr":"127.0.0.1:0""#,
            "sql_http_addr",
        ),
        (
            r#""profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":2,"ha_role":"primary","ha_node_id":"a","ha_listen":"127.0.0.1:7000","ha_peers":["a=127.0.0.1:7000"]"#,
            "cannot be combined with HA configuration",
        ),
        (
            r#""profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_dirs":["/tmp/a","/tmp/b"],"cluster_shard_count":1"#,
            "must match cluster_shard_dirs length",
        ),
    ];
    for (idx, (extra, needle)) in cases.into_iter().enumerate() {
        let data_dir = dir.path().join(format!("data_{idx}"));
        let config = write_config(
            &dir,
            &format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,{extra}}}"#,
                json_string(data_dir.to_str().unwrap())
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


#[cfg(unix)]
#[test]
fn sharded_pgwire_cluster_tls_scram_control_plane_status_and_restart() {
    let dir = TempDir::new("pg_e2e");
    let data_dir = dir.path().join("data");
    let cert = dir.path().join("server_cert.pem");
    let key = dir.path().join("server_key.pem");
    let ca = dir.path().join("ca_cert.pem");
    fs::write(&cert, include_bytes!("fixtures/server_cert.pem")).unwrap();
    fs::write(&key, include_bytes!("fixtures/server_key.pem")).unwrap();
    fs::write(&ca, include_bytes!("fixtures/ca_cert.pem")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"cluster","cluster_pg_addr":"127.0.0.1:0","cluster_shard_count":2,"cluster_control_addr":"127.0.0.1:0","cluster_node_id":1,"cluster_token":"ctl-token","cluster_tls_ca":{},"users":["alice:admin:pw"],"tls_cert":{},"tls_key":{},"require_tls":true,"shutdown_grace_ms":500}}"#,
            json_string(data_dir.to_str().unwrap()),
            json_string(ca.to_str().unwrap()),
            json_string(cert.to_str().unwrap()),
            json_string(key.to_str().unwrap()),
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
    let mut first = String::new();
    stdout.read_line(&mut first).unwrap();
    assert!(
        first.starts_with("AxionDB sharded PGWire listening on 127.0.0.1:"),
        "unexpected startup line: {first:?}"
    );
    let pg_addr = first
        .split_once("listening on ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap()
        .to_string();
    let mut control_line = String::new();
    stdout.read_line(&mut control_line).unwrap();
    assert!(
        control_line.starts_with("AxionDB cluster control plane listening on 127.0.0.1:"),
        "unexpected control line: {control_line:?}"
    );
    let control_addr = control_line
        .split_once("listening on ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap()
        .to_string();

    // Plaintext startup fails closed when TLS is required.
    let plain = PgClient::connect_with_password(
        TcpStream::connect(&pg_addr).unwrap(),
        "alice",
        "axiondb",
        Some("pw"),
        false,
    );
    assert!(plain.is_err());

    let tls = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let stream = TcpStream::connect(&pg_addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut client = PgClient::connect_tls(stream, "alice", "axiondb", Some("pw"), tls, "localhost").unwrap();
    let ddl = client
        .query("CREATE TABLE items (id INT PRIMARY KEY, note TEXT NOT NULL)")
        .unwrap();
    assert!(ddl.error.is_none(), "{:?}", ddl.error);
    let mut values = Vec::new();
    for id in 1..=20_i64 {
        values.push(format!("({id}, 'row-{id}')"));
    }
    let inserted = client
        .query(&format!("INSERT INTO items VALUES {}", values.join(", ")))
        .unwrap();
    assert!(inserted.error.is_none(), "{:?}", inserted.error);
    let rows = client
        .query("SELECT note FROM items WHERE id = 17")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Some("row-17".to_string())]]);
    let count = client.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(count.rows, vec![vec![Some("20".to_string())]]);

    // CLI diagnostics query the live control plane node.
    let status_output = axion()
        .arg("cluster")
        .arg("status")
        .arg("--addr")
        .arg(&control_addr)
        .arg("--token")
        .arg("ctl-token")
        .arg("--tls-ca")
        .arg(&ca)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        status_output.status.success(),
        "cluster status failed: {}",
        String::from_utf8_lossy(&status_output.stderr)
    );
    let status_json = String::from_utf8_lossy(&status_output.stdout);
    assert!(status_json.contains("\"role\":\"leader\""), "{status_json}");
    assert!(status_json.contains("\"node_id\":1"), "{status_json}");
    assert!(status_json.contains("\"term\":"), "{status_json}");
    assert!(status_json.contains("\"epoch\":"), "{status_json}");
    assert!(status_json.contains("\"high_water\":1"), "{status_json}");
    // Wrong token fails closed for diagnostics too.
    let bad_status = axion()
        .arg("cluster")
        .arg("status")
        .arg("--addr")
        .arg(&control_addr)
        .arg("--token")
        .arg("wrong")
        .arg("--tls-ca")
        .arg(&ca)
        .output()
        .unwrap();
    assert!(!bad_status.status.success());

    client.close().unwrap();
    drop(stdout);
    stop_gracefully(&mut child);

    // Restart from the same directories: sharded shard data and control metadata persist.
    let mut child3 = axion()
        .arg("serve")
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout3 = BufReader::new(child3.stdout.take().unwrap());
    let mut line3 = String::new();
    stdout3.read_line(&mut line3).unwrap();
    assert!(line3.starts_with("AxionDB sharded PGWire listening on 127.0.0.1:"), "{line3:?}");
    let pg_addr2 = line3
        .split_once("listening on ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap()
        .to_string();
    let tls2 = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let stream2 = TcpStream::connect(&pg_addr2).unwrap();
    stream2.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut client2 = PgClient::connect_tls(stream2, "alice", "axiondb", Some("pw"), tls2, "localhost").unwrap();
    let persisted = client2.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(persisted.rows, vec![vec![Some("20".to_string())]]);
    drop(client2);
    drop(stdout3);
    stop_gracefully(&mut child3);
}


#[cfg(unix)]
#[test]
fn sharded_cluster_bounded_sync_shard_replication_and_failover_promotion() {
    let dir = TempDir::new("repl_e2e");
    let data_dir = dir.path().join("data");
    let mut replicas = Vec::new();
    let mut replica_dirs = Vec::new();
    let mut replica_addrs = Vec::new();
    for shard in 0..2usize {
        let rdir = dir.path().join(format!("replica-{shard}"));
        replica_dirs.push(rdir.clone());
        let mut child = axion()
            .arg("cluster")
            .arg("replica")
            .arg("--shard")
            .arg(shard.to_string())
            .arg("--addr")
            .arg("127.0.0.1:0")
            .arg("--data-dir")
            .arg(&rdir)
            .arg("--token")
            .arg("repl-token")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        assert!(
            line.starts_with("AxionDB shard replica listening on 127.0.0.1:"),
            "replica startup failed: {line:?}"
        );
        let addr = line
            .split_once("listening on ")
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .unwrap()
            .to_string();
        replica_addrs.push(addr);
        replicas.push((child, stdout));
    }
    let remote = format!(
        r#"["0={}","1={}"]"#,
        replica_addrs[0], replica_addrs[1]
    );
    let config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_count":2,"sql_http_token":"shard-token","cluster_shard_replicas":{},"cluster_replica_token":"repl-token","shutdown_grace_ms":500}}"#,
            json_string(data_dir.to_str().unwrap()),
            remote
        ),
    );
    let (mut primary, _stdout, addr) = spawn_serve(&config, "repl_primary");
    let token = Some("shard-token");
    let (status, body) = post_query(
        &addr,
        token,
        r#"{"sql":"CREATE TABLE items (id INT PRIMARY KEY, note TEXT NOT NULL)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    // Insert rows that span both shard groups.
    let mut values = Vec::new();
    for id in 1..=20_i64 {
        values.push(format!("({id}, 'row-{id}')"));
    }
    let sql = format!("INSERT INTO items VALUES {}", values.join(", "));
    let (status, body) = post_query(
        &addr,
        token,
        &format!("{{\"sql\":{}}}", json_string(&sql)),
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = post_query(&addr, token, r#"{"sql":"SELECT COUNT(*) FROM items"}"#);
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("20"), "{body}");
    stop_gracefully(&mut primary);

    // Replicas received synchronous frames; stop them and promote their data
    // directories as the new primary shard dirs.
    for (mut child, stdout) in replicas {
        drop(stdout);
        stop_gracefully(&mut child);
    }
    let promote_config = write_config(
        &dir,
        &format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"profile":"cluster","cluster_http_addr":"127.0.0.1:0","cluster_shard_dirs":[{},{}],"cluster_coordinator_dirs":[{}],"sql_http_token":"shard-token","shutdown_grace_ms":500}}"#,
            json_string(dir.path().join("promoted-meta").to_str().unwrap()),
            json_string(replica_dirs[0].to_str().unwrap()),
            json_string(replica_dirs[1].to_str().unwrap()),
            json_string(dir.path().join("promoted-coord").to_str().unwrap()),
        ),
    );
    let (mut promoted, _stdout, paddr) = spawn_serve(&promote_config, "promoted");
    let (status, body) = post_query(&paddr, token, r#"{"sql":"SELECT COUNT(*) FROM items"}"#);
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("20"), "{body}");
    let (status, body) = post_query(
        &paddr,
        token,
        r#"{"sql":"SELECT note FROM items WHERE id = 13"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("row-13"), "{body}");
    stop_gracefully(&mut promoted);
}
