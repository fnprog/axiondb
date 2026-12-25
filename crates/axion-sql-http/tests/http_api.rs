use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_sql_http::json::{parse_json, JsonValue};
use axion_sql_http::{SqlHttpConfig, SqlHttpServer};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_sql_http_test_{}_{}_{}",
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
    addr: SocketAddr,
}

fn start_server(label: &str, config: SqlHttpConfig, setup_sql: &str) -> TestServer {
    let dir = TempDir::new(label);
    let env = OsEnv::new(dir.0.clone()).expect("open OsEnv");
    let mut engine = TableEngine::open_owned(env, "sql_http_test").expect("open table engine");
    if !setup_sql.trim().is_empty() {
        engine.execute_sql(setup_sql).expect("setup SQL");
    }
    let server = SqlHttpServer::bind("127.0.0.1:0", engine, config).expect("bind server");
    let addr = server.local_addr();
    TestServer {
        _dir: dir,
        _server: server,
        addr,
    }
}

fn raw_request(addr: SocketAddr, raw: &[u8]) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(raw).expect("write request");
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read response");
    let text = String::from_utf8(response).expect("response UTF-8");
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP response split");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("status code");
    (status, head.to_string(), body.to_string())
}

fn http_post(
    addr: SocketAddr,
    path: &str,
    body: &str,
    extra_headers: &[(&str, &str)],
) -> (u16, String, String) {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request.push_str(body);
    raw_request(addr, request.as_bytes())
}

fn http_get(addr: SocketAddr, path: &str, extra_headers: &[(&str, &str)]) -> (u16, String, String) {
    let mut request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n");
    for (name, value) in extra_headers {
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    raw_request(addr, request.as_bytes())
}

fn parse_body(body: &str) -> JsonValue {
    parse_json(body).unwrap_or_else(|err| panic!("invalid response JSON ({err}): {body}"))
}

fn field<'a>(value: &'a JsonValue, name: &str) -> &'a JsonValue {
    value
        .as_object()
        .unwrap_or_else(|| panic!("expected object"))
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("missing field {name}"))
}

fn results(value: &JsonValue) -> &[JsonValue] {
    field(value, "results").as_array().expect("results array")
}

fn rows_of(result: &JsonValue) -> &[JsonValue] {
    field(result, "rows").as_array().expect("rows array")
}

#[test]
fn query_params_truncation_escaping_and_deterministic_order() {
    let server = start_server(
        "basic",
        SqlHttpConfig::default(),
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT DEFAULT 1);
         INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');",
    );
    let (status, head, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"INSERT INTO items (id, name, qty) VALUES ($1, $2, $3)","params":[3,"O'Brien \"quoted\"\nline",5]}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    assert!(head.contains("Content-Type: application/json"));
    let parsed = parse_body(&body);
    assert_eq!(field(&parsed, "ok"), &JsonValue::Bool(true));
    let inserted = &results(&parsed)[0];
    assert_eq!(
        field(inserted, "kind"),
        &JsonValue::String("command".into())
    );
    assert_eq!(
        field(inserted, "command"),
        &JsonValue::String("INSERT 0 1".into())
    );

    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id, name, qty FROM items ORDER BY id"}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let result = &results(&parsed)[0];
    assert_eq!(field(result, "kind"), &JsonValue::String("rows".into()));
    let columns = field(result, "columns").as_array().unwrap();
    assert_eq!(columns.len(), 3);
    assert_eq!(field(&columns[0], "name"), &JsonValue::String("id".into()));
    assert_eq!(field(&columns[0], "type"), &JsonValue::String("int".into()));
    assert_eq!(
        field(&columns[1], "name"),
        &JsonValue::String("name".into())
    );
    assert_eq!(
        field(&columns[1], "type"),
        &JsonValue::String("text".into())
    );
    let rows = rows_of(result);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[2].as_array().unwrap()[1],
        JsonValue::String("O'Brien \"quoted\"\nline".into())
    );
    assert!(field(result, "plan").as_str().is_some());
    assert_eq!(field(result, "row_count"), &JsonValue::Int(3));
    assert_eq!(field(result, "truncated"), &JsonValue::Bool(false));
    // JSON escaping must not embed raw newlines in the response body.
    assert!(!body.contains("O'Brien \"quoted\"\nline"));
    assert!(body.contains("\\\"quoted\\\"\\nline"));

    // Explicit max_rows truncates deterministically and reports the flag.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM items ORDER BY id","max_rows":1}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let result = &results(&parsed)[0];
    assert_eq!(rows_of(result).len(), 1);
    assert_eq!(field(result, "row_count"), &JsonValue::Int(1));
    assert_eq!(field(result, "truncated"), &JsonValue::Bool(true));

    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM items ORDER BY id","max_rows":0}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let result = &results(&parsed)[0];
    assert_eq!(rows_of(result).len(), 0);
    assert_eq!(field(result, "truncated"), &JsonValue::Bool(true));

    // Positional parameters outside string literals and inside strings/comments.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM items WHERE name = $1 ORDER BY id","params":["alpha"]}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    assert_eq!(rows_of(&results(&parsed)[0]).len(), 1);

    // Placeholder-like text in a string literal/comment is not substituted.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM items WHERE name = '$1' -- $1\nORDER BY id","params":[]}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    assert_eq!(rows_of(&results(&parsed)[0]).len(), 0);

    // Parameter values are escaped as SQL literals, not concatenated raw.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM items WHERE name = $1","params":["x'' OR 1=1 --"]}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    assert_eq!(rows_of(&results(&parsed)[0]).len(), 0);
    let (status, _, body) = http_get(server.addr, "/tables", &[]);
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"items\""));
}

#[test]
fn health_tables_schema_methods_and_cli_style_requests() {
    let server = start_server(
        "schema",
        SqlHttpConfig::default(),
        "CREATE TABLE parents (id INT PRIMARY KEY, code TEXT UNIQUE NOT NULL DEFAULT 'x');
         CREATE TABLE children (
            id INT PRIMARY KEY,
            parent_id INT REFERENCES parents(id),
            label TEXT,
            double_id INT GENERATED ALWAYS AS (ABS(id)) STORED
         );
         CREATE INDEX idx_children_label ON children (label);",
    );
    let (status, _, body) = http_get(server.addr, "/health", &[]);
    assert_eq!(status, 200);
    let parsed = parse_body(&body);
    assert_eq!(field(&parsed, "ok"), &JsonValue::Bool(true));
    assert_eq!(field(&parsed, "status"), &JsonValue::String("ok".into()));
    assert_eq!(field(&parsed, "read_only"), &JsonValue::Bool(false));

    let (status, _, body) = http_get(server.addr, "/tables", &[]);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "{\"ok\":true,\"tables\":[\"children\",\"parents\"]}");

    let (status, _, body) = http_get(server.addr, "/schema", &[]);
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let tables = field(&parsed, "tables").as_array().unwrap();
    assert_eq!(tables.len(), 2);
    assert_eq!(
        field(&tables[0], "name"),
        &JsonValue::String("children".into())
    );
    let cols = field(&tables[0], "columns").as_array().unwrap();
    assert_eq!(
        field(&cols[3], "name"),
        &JsonValue::String("double_id".into())
    );
    assert!(field(&cols[3], "generated")
        .as_str()
        .unwrap()
        .to_ascii_lowercase()
        .contains("abs"));
    let indexes = field(&tables[0], "indexes").as_array().unwrap();
    assert_eq!(indexes.len(), 1);
    assert_eq!(
        field(&indexes[0], "columns").as_array().unwrap()[0],
        JsonValue::String("label".into())
    );
    let fks = field(&tables[0], "foreign_keys").as_array().unwrap();
    assert_eq!(fks.len(), 1);
    assert_eq!(
        field(&fks[0], "references_table"),
        &JsonValue::String("parents".into())
    );
    let parent_cols = field(&tables[1], "columns").as_array().unwrap();
    assert_eq!(
        field(&parent_cols[1], "default"),
        &JsonValue::String("x".into())
    );

    let (status, _, body) = http_get(server.addr, "/query", &[]);
    assert_eq!(status, 405, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("0A000".into())
    );
    let (status, _, body) = http_get(server.addr, "/missing", &[]);
    assert_eq!(status, 404, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("0A000".into())
    );

    // OPTIONS preflight needs no auth and returns 204.
    let (status, _, body) = raw_request(
        server.addr,
        b"OPTIONS /query HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
    );
    assert_eq!(status, 204);
    assert!(body.is_empty());
}

#[test]
fn auth_token_api_key_and_read_only_enforcement() {
    let mut config = SqlHttpConfig::default();
    config.auth_token = Some("s3cret-token".into());
    config.read_only = true;
    let server = start_server(
        "auth_ro",
        config,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10);",
    );

    // Health is public.
    let (status, _, _) = http_get(server.addr, "/health", &[]);
    assert_eq!(status, 200);

    let (status, head, body) =
        http_post(server.addr, "/query", r#"{"sql":"SELECT id FROM t"}"#, &[]);
    assert_eq!(status, 401, "{body}");
    assert!(head
        .to_ascii_lowercase()
        .contains("www-authenticate: bearer"));
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("28000".into())
    );

    let (status, _, _) = http_get(server.addr, "/tables", &[("Authorization", "Bearer wrong")]);
    assert_eq!(status, 401);
    let (status, _, _) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM t"}"#,
        &[("X-API-Key", "wrong-key")],
    );
    assert_eq!(status, 401);

    // Both bearer and API-key forms are accepted.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id, v FROM t"}"#,
        &[("Authorization", "Bearer s3cret-token")],
    );
    assert_eq!(status, 200, "{body}");
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT COUNT(*) FROM t"}"#,
        &[("X-API-Key", "s3cret-token")],
    );
    assert_eq!(status, 200, "{body}");
    let (status, _, _) = http_get(
        server.addr,
        "/schema",
        &[("Authorization", "Bearer s3cret-token")],
    );
    assert_eq!(status, 200);

    // Read-only mode rejects writes with SQLSTATE 42501 and leaves data intact.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"INSERT INTO t VALUES (2, 20)"}"#,
        &[("Authorization", "Bearer s3cret-token")],
    );
    assert_eq!(status, 403, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("42501".into())
    );

    let mut config = SqlHttpConfig::default();
    config.auth_token = Some("write-token".into());
    let write_server = start_server("auth_rw", config, "CREATE TABLE t (id INT PRIMARY KEY);");
    let (status, _, body) = http_post(
        write_server.addr,
        "/query",
        r#"{"sql":"INSERT INTO t VALUES (1); SELECT id FROM t"}"#,
        &[("X-API-Key", "write-token")],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let items = results(&parsed);
    assert_eq!(items.len(), 2);
    assert_eq!(
        field(&items[0], "kind"),
        &JsonValue::String("command".into())
    );
    assert_eq!(field(&items[1], "kind"), &JsonValue::String("rows".into()));
}

#[test]
fn malformed_requests_sql_errors_and_limits() {
    let mut config = SqlHttpConfig::default();
    config.max_request_bytes = 512;
    config.max_sql_bytes = 120;
    config.max_result_rows = 2;
    config.max_response_bytes = 8 * 1024;
    config.max_statements = 2;
    let server = start_server(
        "errors",
        config,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');",
    );

    for (body, expected_state) in [
        ("{", "22P02"),
        ("[]", "22P02"),
        (r#"{"sql":"SELECT 1"} trailing"#, "22P02"),
        ("{}", "42601"),
        (r#"{"sql":""}"#, "42601"),
        (r#"{"sql":"SELECT 1","extra":true}"#, "22023"),
        (r#"{"sql":"SELECT $1"}"#, "42P02"),
        (r#"{"sql":"SELECT $2","params":[1]}"#, "42P02"),
        (r#"{"sql":"SELECT id FROM missing"}"#, "42P01"),
        (r#"{"sql":"SELECT FROM"}"#, "42601"),
        (r#"{"sql":"INSERT INTO t VALUES (1, 'dup')"}"#, "23505"),
        (r#"{"sql":"SELECT 1; SELECT 2; SELECT 3"}"#, "54000"),
    ] {
        let (status, _, response) = http_post(server.addr, "/query", body, &[]);
        assert_eq!(status, 400, "body={body} response={response}");
        let parsed = parse_body(&response);
        assert_eq!(field(&parsed, "ok"), &JsonValue::Bool(false));
        assert_eq!(
            field(&parsed, "sqlstate"),
            &JsonValue::String(expected_state.into()),
            "body={body} response={response}"
        );
        assert!(field(&parsed, "error").as_str().is_some());
    }

    // Configured max_result_rows clamps requests asking for more.
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT id FROM t ORDER BY id","max_rows":99}"#,
        &[],
    );
    assert_eq!(status, 200, "{body}");
    let parsed = parse_body(&body);
    let result = &results(&parsed)[0];
    assert_eq!(rows_of(result).len(), 2);
    assert_eq!(field(result, "truncated"), &JsonValue::Bool(true));

    // Oversized request body (Content-Length over limit).
    let big = format!("{{\"sql\":\"{}\"}}", "x".repeat(600));
    let (status, _, body) = http_post(server.addr, "/query", &big, &[]);
    assert_eq!(status, 413, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("54000".into())
    );

    // SQL text over max_sql_bytes (but request body under max_request_bytes).
    let long_sql = format!("{{\"sql\":\"SELECT {} FROM t\"}}", " ".repeat(130));
    assert!(long_sql.len() <= 512);
    let (status, _, body) = http_post(server.addr, "/query", &long_sql, &[]);
    assert_eq!(status, 413, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("54000".into())
    );

    // Malformed HTTP request lines/headers/body framing.
    let (status, _, body) = raw_request(server.addr, b"GARBAGE\r\n\r\n");
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("08P01".into())
    );
    let (status, _, body) = raw_request(
        server.addr,
        b"POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Length: nope\r\n\r\n",
    );
    assert_eq!(status, 400, "{body}");
    let (status, _, body) = raw_request(
        server.addr,
        b"POST /query HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    );
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("0A000".into())
    );
    let (status, _, body) = raw_request(
        server.addr,
        b"POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n{}",
    );
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("08P01".into())
    );
}

#[test]
fn response_size_limit_and_concurrent_requests() {
    let mut config = SqlHttpConfig::default();
    config.max_response_bytes = 150;
    let server = start_server(
        "limits",
        config,
        "CREATE TABLE t (id INT PRIMARY KEY, payload TEXT);
         INSERT INTO t VALUES (1, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');",
    );
    let (status, _, body) = http_post(
        server.addr,
        "/query",
        r#"{"sql":"SELECT payload FROM t"}"#,
        &[],
    );
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        field(&parse_body(&body), "sqlstate"),
        &JsonValue::String("54000".into())
    );
    let (status, _, body) = http_get(server.addr, "/tables", &[]);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "{\"ok\":true,\"tables\":[\"t\"]}");

    let server = start_server(
        "concurrent",
        SqlHttpConfig::default(),
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);
         INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);",
    );
    let mut handles = Vec::new();
    for worker in 0..4 {
        let addr = server.addr;
        handles.push(thread::spawn(move || {
            for _ in 0..5 {
                let sql = format!(
                    r#"{{"sql":"SELECT id, v FROM t WHERE id = $1","params":[{}]}}"#,
                    (worker % 3) + 1
                );
                let (status, _, body) = http_post(addr, "/query", &sql, &[]);
                assert_eq!(status, 200, "{body}");
                let parsed = parse_body(&body);
                assert_eq!(rows_of(&results(&parsed)[0]).len(), 1);
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
}
#[test]
fn security_headers_strict_header_parsing_and_token_length_independence() {
    let mut config = SqlHttpConfig::default();
    config.auth_token = Some("long-secret-token-value".into());
    let server = start_server("sec_headers", config, "CREATE TABLE t (id INT PRIMARY KEY);");

    let (status, head, _) = http_get(server.addr, "/health", &[]);
    assert_eq!(status, 200);
    for header in [
        "x-content-type-options: nosniff",
        "cache-control: no-store",
        "x-frame-options: deny",
        "referrer-policy: no-referrer",
        "content-security-policy: default-src 'none'; frame-ancestors 'none'",
    ] {
        assert!(
            head.to_ascii_lowercase().contains(header),
            "missing {header}: {head}"
        );
    }
    let (status, head, _) = http_get(
        server.addr,
        "/tables",
        &[("Authorization", "Bearer long-secret-token-value")],
    );
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("x-content-type-options: nosniff"));

    // Wrong tokens of shorter, equal-wrong, and longer lengths all fail identically.
    for token in ["x", "long-secret-token-valuf", "short", &"x".repeat(4096)] {
        let (status, _, body) = http_get(
            server.addr,
            "/tables",
            &[("Authorization", &format!("Bearer {token}"))],
        );
        assert_eq!(status, 401, "token length {} unexpectedly accepted: {body}", token.len());
        assert!(body.contains("missing or invalid authentication token"));

        let (status, _, _) = http_get(server.addr, "/tables", &[("X-API-Key", token)]);
        assert_eq!(status, 401);
    }

    for raw in [
        &b"GET /tables HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer a\r\nAuthorization: Bearer b\r\n\r\n"[..],
        &b"GET /tables HTTP/1.1\r\nHost: localhost\r\nX-Test: bad\x01value\r\n\r\n"[..],
        &b"GET /tables HTTP/1.1\r\nHost: localhost\r\n: empty-name\r\n\r\n"[..],
        &b"GET /tables HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n"[..],
    ] {
        let (status, _, _) = raw_request(server.addr, raw);
        assert_eq!(status, 400, "malformed header request accepted: {:?}", String::from_utf8_lossy(raw));
    }
}
