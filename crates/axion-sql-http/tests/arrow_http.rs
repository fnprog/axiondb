use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axion_hal::OsEnv;
use axion_schema::{TableEngine, Value};
use axion_sql_http::json::{parse_json, JsonValue};
use axion_sql_http::{SqlHttpConfig, SqlHttpServer};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_sql_http_arrow_{}_{}_{}",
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

fn start_server(
    label: &str,
    config: SqlHttpConfig,
    setup: impl FnOnce(&mut TableEngine<OsEnv>),
) -> TestServer {
    let dir = TempDir::new(label);
    let env = OsEnv::new(dir.0.clone()).expect("open OsEnv");
    let mut engine = TableEngine::open_owned(env, "sql_http_arrow_test").expect("open engine");
    setup(&mut engine);
    let server = SqlHttpServer::bind("127.0.0.1:0", engine, config).expect("bind server");
    let addr = server.local_addr();
    TestServer {
        _dir: dir,
        _server: server,
        addr,
    }
}

fn raw_request(
    addr: SocketAddr,
    path: &str,
    method: &str,
    body: &[u8],
    headers: &[(&str, &str)],
) -> (u16, String, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read response");
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP split");
    let head = String::from_utf8(response[..split].to_vec()).expect("head UTF-8");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("status");
    (status, head, response[split + 4..].to_vec())
}

fn post(
    addr: SocketAddr,
    path: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> (u16, String, Vec<u8>) {
    raw_request(addr, path, "POST", body.as_bytes(), headers)
}

fn get(addr: SocketAddr, path: &str, headers: &[(&str, &str)]) -> (u16, String, Vec<u8>) {
    raw_request(addr, path, "GET", b"", headers)
}

fn parse_json_body(body: &[u8]) -> JsonValue {
    parse_json(std::str::from_utf8(body).expect("JSON UTF-8")).expect("valid JSON")
}

fn field<'a>(value: &'a JsonValue, name: &str) -> &'a JsonValue {
    value
        .as_object()
        .unwrap()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("missing field {name}"))
}

fn sqlstate(body: &[u8]) -> String {
    field(&parse_json_body(body), "sqlstate")
        .as_str()
        .expect("sqlstate string")
        .to_string()
}

fn read_u16(bytes: &[u8], pos: usize) -> u16 {
    u16::from_le_bytes(bytes[pos..pos + 2].try_into().unwrap())
}

fn read_u32(bytes: &[u8], pos: usize) -> u32 {
    u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap())
}

fn read_i16(bytes: &[u8], pos: usize) -> i16 {
    i16::from_le_bytes(bytes[pos..pos + 2].try_into().unwrap())
}

fn read_i32(bytes: &[u8], pos: usize) -> i32 {
    i32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap())
}

fn read_i64(bytes: &[u8], pos: usize) -> i64 {
    i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap())
}

fn table_pos(fb: &[u8]) -> usize {
    read_u32(fb, 0) as usize
}

fn field_pos(fb: &[u8], table: usize, voffset: usize) -> Option<usize> {
    let vtable = (table as isize - read_i32(fb, table) as isize) as usize;
    let vtable_len = read_u16(fb, vtable) as usize;
    if voffset >= vtable_len {
        return None;
    }
    let offset = read_u16(fb, vtable + voffset) as usize;
    (offset != 0).then(|| table + offset)
}

fn target(fb: &[u8], offset_field: usize) -> usize {
    offset_field + read_u32(fb, offset_field) as usize
}

fn read_string(fb: &[u8], pos: usize) -> String {
    let len = read_u32(fb, pos) as usize;
    String::from_utf8(fb[pos + 4..pos + 4 + len].to_vec()).unwrap()
}

// Independent minimal Arrow IPC stream parser used to validate writer bytes in
// default (no-arrow-feature) builds.
#[derive(Debug)]
struct ParsedField {
    name: String,
    nullable: bool,
    type_tag: u8,
    type_detail: String,
}

#[derive(Debug)]
struct ParsedBatch {
    rows: i64,
    nodes: Vec<(i64, i64)>,
    buffers: Vec<(i64, i64)>,
}

#[derive(Debug)]
struct ParsedStream {
    fields: Vec<ParsedField>,
    batches: Vec<ParsedBatch>,
}

fn parse_ipc_stream(bytes: &[u8]) -> ParsedStream {
    let mut pos = 0usize;
    let mut fields = Vec::new();
    let mut batches = Vec::new();
    let mut saw_eos = false;
    while pos < bytes.len() {
        assert_eq!(&bytes[pos..pos + 4], &[0xFF, 0xFF, 0xFF, 0xFF]);
        let meta_len = read_i32(bytes, pos + 4);
        pos += 8;
        if meta_len == 0 {
            assert_eq!(pos, bytes.len(), "EOS must terminate the stream");
            saw_eos = true;
            break;
        }
        let meta_len = meta_len as usize;
        assert_eq!(meta_len % 8, 0, "metadata must be 8-byte padded");
        let meta = &bytes[pos..pos + meta_len];
        pos += meta_len;
        let message = table_pos(meta);
        assert_eq!(
            field_pos(meta, message, 4).map(|p| read_i16(meta, p)),
            Some(4)
        );
        let header_type = field_pos(meta, message, 6).map(|p| meta[p]).unwrap();
        let header = target(meta, field_pos(meta, message, 8).unwrap());
        let body_len = field_pos(meta, message, 10)
            .map(|p| read_i64(meta, p))
            .unwrap_or(0) as usize;
        pos += body_len;
        assert_eq!(body_len % 8, 0, "body must be 8-byte aligned");
        match header_type {
            1 => {
                // Schema
                assert_eq!(body_len, 0);
                let fields_vec = target(meta, field_pos(meta, header, 6).unwrap());
                let count = read_u32(meta, fields_vec) as usize;
                for idx in 0..count {
                    let field = target(meta, fields_vec + 4 + idx * 4);
                    let name = read_string(meta, target(meta, field_pos(meta, field, 4).unwrap()));
                    let nullable = field_pos(meta, field, 6)
                        .map(|p| meta[p] != 0)
                        .unwrap_or(false);
                    let type_tag = field_pos(meta, field, 8).map(|p| meta[p]).unwrap_or(0);
                    let type_table = target(meta, field_pos(meta, field, 10).unwrap());
                    let type_detail = match type_tag {
                        2 => format!(
                            "int{}{}",
                            field_pos(meta, type_table, 4)
                                .map(|p| read_i32(meta, p))
                                .unwrap_or(32),
                            if field_pos(meta, type_table, 6)
                                .map(|p| meta[p] != 0)
                                .unwrap_or(false)
                            {
                                "s"
                            } else {
                                "u"
                            }
                        ),
                        3 => format!(
                            "float{}",
                            field_pos(meta, type_table, 4)
                                .map(|p| read_i16(meta, p))
                                .unwrap_or(0)
                        ),
                        8 => format!(
                            "date{}",
                            field_pos(meta, type_table, 4)
                                .map(|p| read_i16(meta, p))
                                .unwrap_or(0)
                        ),
                        10 => format!(
                            "ts{}",
                            field_pos(meta, type_table, 4)
                                .map(|p| read_i16(meta, p))
                                .unwrap_or(0)
                        ),
                        _ => String::new(),
                    };
                    fields.push(ParsedField {
                        name,
                        nullable,
                        type_tag,
                        type_detail,
                    });
                }
            }
            3 => {
                // RecordBatch
                let rows = field_pos(meta, header, 4)
                    .map(|p| read_i64(meta, p))
                    .unwrap_or(0);
                let nodes_vec = target(meta, field_pos(meta, header, 6).unwrap());
                let node_count = read_u32(meta, nodes_vec) as usize;
                let nodes = (0..node_count)
                    .map(|idx| {
                        let base = nodes_vec + 4 + idx * 16;
                        (read_i64(meta, base), read_i64(meta, base + 8))
                    })
                    .collect();
                let buffers_vec = target(meta, field_pos(meta, header, 8).unwrap());
                let buffer_count = read_u32(meta, buffers_vec) as usize;
                let buffers: Vec<(i64, i64)> = (0..buffer_count)
                    .map(|idx| {
                        let base = buffers_vec + 4 + idx * 16;
                        (read_i64(meta, base), read_i64(meta, base + 8))
                    })
                    .collect();
                for &(offset, length) in &buffers {
                    assert_eq!(offset % 8, 0);
                    assert!(offset >= 0 && length >= 0);
                    assert!((offset + length) as usize <= body_len);
                }
                batches.push(ParsedBatch {
                    rows,
                    nodes,
                    buffers,
                });
            }
            other => panic!("unexpected message header type {other}"),
        }
    }
    assert!(saw_eos, "missing Arrow IPC end-of-stream marker");
    ParsedStream { fields, batches }
}

fn install_items(engine: &mut TableEngine<OsEnv>) {
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                ratio FLOAT,
                active BOOL NOT NULL,
                payload BLOB,
                day DATE,
                ts TIMESTAMP
            );",
        )
        .unwrap();
    engine
        .insert_rows(
            "items",
            vec![
                vec![
                    Value::Int(1),
                    Value::Text("alpha".into()),
                    Value::Float(1.5),
                    Value::Bool(true),
                    Value::Blob(vec![1, 2, 3]),
                    Value::Date(19_723),
                    Value::Timestamp(1_700_000_000_000_000),
                ],
                vec![
                    Value::Int(2),
                    Value::Text("beta".into()),
                    Value::Null,
                    Value::Bool(false),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
        )
        .unwrap();
}

#[test]
fn arrow_query_schema_and_metadata_endpoints() {
    let server = start_server("endpoints", SqlHttpConfig::default(), install_items);
    let addr = server.addr;

    // GET /schema-arrow returns a valid schema + empty batch stream.
    let (status, head, body) = get(addr, "/schema-arrow?table=it%65ms", &[]);
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert!(head.contains("Content-Type: application/vnd.apache.arrow.stream"));
    assert!(head.contains("X-Axion-Row-Count: 0"));
    let schema_stream = parse_ipc_stream(&body);
    assert_eq!(schema_stream.fields.len(), 7);
    assert_eq!(schema_stream.fields[0].name, "id");
    assert_eq!(schema_stream.fields[0].type_tag, 2);
    assert_eq!(schema_stream.fields[0].type_detail, "int64s");
    assert!(schema_stream.fields[0].nullable);
    assert_eq!(schema_stream.fields[1].name, "name");
    assert_eq!(schema_stream.fields[1].type_tag, 5);
    assert_eq!(schema_stream.fields[2].type_detail, "float2");
    assert_eq!(schema_stream.fields[3].type_tag, 6);
    assert_eq!(schema_stream.fields[4].type_tag, 4);
    assert_eq!(schema_stream.fields[5].type_detail, "date0");
    assert_eq!(schema_stream.fields[6].type_detail, "ts2");
    assert_eq!(schema_stream.batches.len(), 1);
    assert_eq!(schema_stream.batches[0].rows, 0);

    let query =
        r#"{"sql":"SELECT id, name, ratio, active, payload, day, ts FROM items ORDER BY id"}"#;
    let (status, head, bytes) = post(addr, "/query-arrow", query, &[]);
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    assert!(head.contains("Content-Type: application/vnd.apache.arrow.stream"));
    assert!(head.contains("X-Axion-IPC-Format: stream"));
    assert!(head.contains("X-Axion-Row-Count: 2"));
    assert!(head.contains("X-Axion-Truncated: false"));
    let parsed = parse_ipc_stream(&bytes);
    assert_eq!(parsed.fields.len(), 7);
    assert_eq!(parsed.batches.len(), 1);
    assert_eq!(parsed.batches[0].rows, 2);
    assert_eq!(parsed.batches[0].nodes.len(), 7);
    let null_counts: Vec<i64> = parsed.batches[0].nodes.iter().map(|n| n.1).collect();
    assert_eq!(null_counts, vec![0, 0, 1, 0, 1, 1, 1]);
    assert_eq!(parsed.batches[0].buffers.len(), 2 + 3 + 2 + 2 + 3 + 2 + 2);

    // Deterministic output and /adbc alias.
    let (_, _, again) = post(addr, "/query-arrow", query, &[]);
    assert_eq!(bytes, again);
    let (status, _, adbc) = post(addr, "/adbc", query, &[]);
    assert_eq!(status, 200);
    assert_eq!(bytes, adbc);

    // Parameters, truncation, and empty results.
    let (status, _, bytes) = post(
        addr,
        "/query-arrow",
        r#"{"sql":"SELECT id, name FROM items WHERE id = $1","params":[2]}"#,
        &[],
    );
    assert_eq!(status, 200);
    let parsed = parse_ipc_stream(&bytes);
    assert_eq!(parsed.fields.len(), 2);
    assert_eq!(parsed.batches[0].rows, 1);

    let (status, head, bytes) = post(
        addr,
        "/query-arrow",
        r#"{"sql":"SELECT id FROM items ORDER BY id","max_rows":1}"#,
        &[],
    );
    assert_eq!(status, 200);
    assert!(head.contains("X-Axion-Row-Count: 1"));
    assert!(head.contains("X-Axion-Truncated: true"));
    assert_eq!(parse_ipc_stream(&bytes).batches[0].rows, 1);

    let (status, head, bytes) = post(
        addr,
        "/query-arrow",
        r#"{"sql":"SELECT id FROM items WHERE id = 999"}"#,
        &[],
    );
    assert_eq!(status, 200);
    assert!(head.contains("X-Axion-Row-Count: 0"));
    let parsed = parse_ipc_stream(&bytes);
    assert_eq!(parsed.batches[0].rows, 0);

    // Capability metadata.
    let mut config = SqlHttpConfig::default();
    config.max_result_rows = 7;
    config.max_statements = 3;
    let meta_server = start_server("metadata", config, install_items);
    let (status, _, body) = get(meta_server.addr, "/metadata", &[]);
    assert_eq!(status, 200);
    let meta = parse_json_body(&body);
    assert_eq!(
        field(&meta, "service"),
        &JsonValue::String("axion-sql-http".into())
    );
    assert_eq!(field(&meta, "arrow_ipc"), &JsonValue::Bool(true));
    assert!(matches!(
        field(&meta, "arrow_feature_enabled"),
        &JsonValue::Bool(_)
    ));
    assert_eq!(
        field(&field(&meta, "limits"), "max_result_rows"),
        &JsonValue::Int(7)
    );
    assert_eq!(
        field(&field(&meta, "limits"), "max_statements"),
        &JsonValue::Int(3)
    );
    assert_eq!(field(&meta, "auth_required"), &JsonValue::Bool(false));
    assert_eq!(field(&meta, "read_only"), &JsonValue::Bool(false));
    let endpoints = field(&meta, "endpoints").as_array().unwrap();
    assert!(endpoints.contains(&JsonValue::String("/query-arrow".into())));
    assert!(endpoints.contains(&JsonValue::String("/schema-arrow".into())));
    assert!(endpoints.contains(&JsonValue::String("/metadata".into())));
}

#[test]
fn arrow_endpoint_auth_errors_and_limits() {
    let mut config = SqlHttpConfig::default();
    config.auth_token = Some("arrow-secret".into());
    let server = start_server("auth", config, install_items);
    let addr = server.addr;

    let query = r#"{"sql":"SELECT id FROM items ORDER BY id"}"#;
    let (status, _, body) = post(addr, "/query-arrow", query, &[]);
    assert_eq!(status, 401);
    assert_eq!(sqlstate(&body), "28000");
    let (status, _, _) = get(addr, "/schema-arrow?table=items", &[]);
    assert_eq!(status, 401);
    let (status, _, _) = get(addr, "/metadata", &[]);
    assert_eq!(status, 401);
    let auth = [("Authorization", "Bearer arrow-secret")];
    let (status, _, bytes) = post(addr, "/query-arrow", query, &auth);
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    let (status, _, _) = get(addr, "/schema-arrow?table=items", &auth);
    assert_eq!(status, 200);
    let (status, _, body) = get(addr, "/metadata", &auth);
    assert_eq!(status, 200);
    assert_eq!(
        field(&parse_json_body(&body), "auth_required"),
        &JsonValue::Bool(true)
    );

    let ro = start_server(
        "read_only",
        SqlHttpConfig {
            read_only: true,
            ..SqlHttpConfig::default()
        },
        install_items,
    );
    let (status, _, body) = post(
        ro.addr,
        "/query-arrow",
        r#"{"sql":"INSERT INTO items (id, name, active) VALUES (3, 'gamma', true)"}"#,
        &[],
    );
    assert_eq!(status, 403);
    assert_eq!(sqlstate(&body), "42501");
    let (status, _, _) = post(
        ro.addr,
        "/query-arrow",
        r#"{"sql":"SELECT id FROM items ORDER BY id"}"#,
        &[],
    );
    assert_eq!(status, 200);

    let mut config = SqlHttpConfig::default();
    config.max_sql_bytes = 100;
    config.max_response_bytes = 160;
    config.max_request_bytes = 512;
    let limited = start_server("limits", config, install_items);
    let addr = limited.addr;

    for (body, expected_state) in [
        ("{", "22P02"),
        ("{}", "42601"),
        (r#"{"sql":""}"#, "42601"),
        (r#"{"sql":"SELECT $1"}"#, "42P02"),
        (r#"{"sql":"SELECT id FROM missing"}"#, "42P01"),
        (r#"{"sql":"SELECT 1; SELECT 2"}"#, "0A000"),
        (
            r#"{"sql":"CREATE TABLE arrow_ddl (id INT PRIMARY KEY)"}"#,
            "0A000",
        ),
    ] {
        let (status, _, response) = post(addr, "/query-arrow", body, &[]);
        assert_eq!(
            status,
            400,
            "body={body} response={}",
            String::from_utf8_lossy(&response)
        );
        assert_eq!(sqlstate(&response), expected_state, "body={body}");
    }

    // SQL text over max_sql_bytes.
    let long_sql = format!(r#"{{"sql":"SELECT id FROM items -- {}"}}"#, " ".repeat(100));
    let (status, _, body) = post(addr, "/query-arrow", &long_sql, &[]);
    assert_eq!(status, 413);
    assert_eq!(sqlstate(&body), "54000");

    // Response size limit applies to IPC streams too.
    let wide =
        r#"{"sql":"SELECT id, name, ratio, active, payload, day, ts FROM items ORDER BY id"}"#;
    let (status, _, body) = post(addr, "/query-arrow", wide, &[]);
    assert_eq!(status, 400);
    assert_eq!(sqlstate(&body), "54000");
    let (status, _, body) = get(addr, "/schema-arrow?table=items", &[]);
    assert_eq!(status, 400);
    assert_eq!(sqlstate(&body), "54000");

    // Schema-arrow parameter errors.
    let (status, _, body) = get(addr, "/schema-arrow", &[]);
    assert_eq!(status, 400);
    assert_eq!(sqlstate(&body), "42601");
    let (status, _, body) = get(addr, "/schema-arrow?table=missing", &[]);
    assert_eq!(status, 400);
    assert_eq!(sqlstate(&body), "42P01");

    // Wrong method.
    let (status, _, body) = post(addr, "/metadata", "{}", &[]);
    assert_eq!(status, 405);
    assert_eq!(sqlstate(&body), "0A000");
}

#[cfg(feature = "arrow")]
mod arrow_reader_roundtrip {
    use super::*;
    use axion_arrow::ipc_stream_to_record_batches;

    #[test]
    fn arrow_http_stream_decodes_with_apache_arrow() {
        let server = start_server("reader", SqlHttpConfig::default(), install_items);
        let query = r#"{"sql":"SELECT id, name, payload FROM items ORDER BY id"}"#;
        let (status, _, bytes) = post(server.addr, "/query-arrow", query, &[]);
        assert_eq!(status, 200);
        let batches = ipc_stream_to_record_batches(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 3);
        let schema = batch.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(2).name(), "payload");

        let (status, _, schema_bytes) = get(server.addr, "/schema-arrow?table=items", &[]);
        assert_eq!(status, 200);
        let schema_batches = ipc_stream_to_record_batches(&schema_bytes).unwrap();
        assert_eq!(schema_batches.len(), 1);
        assert_eq!(schema_batches[0].num_rows(), 0);
        assert_eq!(schema_batches[0].num_columns(), 7);
    }
}
