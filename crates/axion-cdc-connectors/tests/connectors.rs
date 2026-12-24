use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_cdc_connectors::{
    parse_json, parse_source_record, ApplyOutcome, HttpEndpoint, HttpPollSource, IngestOptions,
    JsonValue, JsonlSource, RetryPolicy, RotatingJsonlSink, RotatingJsonlSinkConfig,
    SinkDispatcher, SourceCheckpoint, SourceMapping, WebhookSink,
};
use axion_hal::{FaultConfig, OsEnv, SimEnv};
use axion_schema::{ChangeEvent, ChangeOp, ChangeSink, JsonlSink, MemorySink, TableEngine, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cdc_connectors_{}_{}_{}",
            label,
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone)]
struct ServerRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct TestHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<ServerRequest>>>,
    handle: Option<JoinHandle<()>>,
}

impl TestHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&ServerRequest) -> (u16, Vec<(String, String)>, Vec<u8>) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_thread = requests.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                        if let Some(req) = read_request(&mut stream) {
                            requests_thread.lock().unwrap().push(req.clone());
                            let (status, headers, body) = handler(&req);
                            let _ = write_response(&mut stream, status, &headers, &body);
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            requests,
            handle: Some(handle),
        }
    }

    fn requests(&self) -> Vec<ServerRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for TestHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Option<ServerRequest> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        match stream.read(&mut chunk) {
            Ok(0) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => return None,
        }
    };
    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let key = name.trim().to_ascii_lowercase();
            let val = value.trim().to_string();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Some(ServerRequest {
        method,
        path,
        headers,
        body,
    })
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn create_items(engine: &mut TableEngine<SimEnv>) {
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT DEFAULT 0);
             CREATE TABLE other (id INT PRIMARY KEY, v TEXT);",
        )
        .unwrap();
}

fn row_values(engine: &TableEngine<impl axion_hal::Environment>, table: &str) -> Vec<Vec<Value>> {
    let mut rows = engine.scan_table(table).unwrap();
    rows.sort_by_key(|row| match &row[0] {
        Value::Int(v) => *v,
        _ => 0,
    });
    rows
}

#[test]
fn jsonl_tail_resume_mapping_dedupe_and_malformed() {
    let dir = TempDir::new("jsonl_source");
    let data = dir.0.join("events.ndjson");
    let checkpoint = dir.0.join("source.checkpoint");
    let mut env = SimEnv::new(7001, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "jsonl_source").unwrap();
    create_items(&mut engine);

    let mapping = SourceMapping::new("orders")
        .with_table("orders", "items")
        .with_column("item_id", "id")
        .with_column("item_name", "name")
        .with_column("amount", "qty");

    let prefix = concat!(
        "{\"id\":\"e1\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":1,\"item_name\":\"apple\",\"amount\":5}}\n",
        "{\"id\":\"e2\",\"op\":\"insert\",\"table\":\"orders\",\"data\":{\"item_id\":2,\"item_name\":\"pear\",\"amount\":7}}\n"
    );
    let partial = "{\"id\":\"e3\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":3";
    let initial = format!("{prefix}{partial}");
    std::fs::write(&data, &initial).unwrap();
    let mut source = JsonlSource::new(&data);
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(
        report.outcomes,
        vec![ApplyOutcome::Inserted, ApplyOutcome::Inserted]
    );
    assert_eq!(report.duplicates, 0);
    assert_eq!(report.malformed, 0);
    // The partial trailing record is not consumed yet.
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(saved.token, format!("offset:{}", prefix.len()));
    assert_eq!(row_values(&engine, "items").len(), 2);

    // Complete the partial record; tailing resumes at the saved offset.
    let rest = ",\"item_name\":\"plum\",\"amount\":9}}\n";
    let mut bytes = std::fs::read(&data).unwrap();
    bytes.extend_from_slice(rest.as_bytes());
    std::fs::write(&data, bytes).unwrap();
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.outcomes, vec![ApplyOutcome::Inserted]);
    assert_eq!(row_values(&engine, "items").len(), 3);

    // Duplicate id is skipped even though the payload changed; malformed records are skipped and
    // later valid records still apply in order.
    let more = concat!(
        "{\"id\":\"e1\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":1,\"item_name\":\"apple\",\"amount\":99}}\n",
        "not json\n",
        "{\"id\":\"badop\",\"op\":\"nope\",\"data\":{\"item_id\":1}}\n",
        "{\"id\":\"e4\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":1,\"item_name\":\"apple\",\"amount\":6}}\n",
        "{\"id\":\"e5\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":1,\"item_name\":\"apple\",\"amount\":6}}\n",
        "{\"id\":\"e6\",\"op\":\"delete\",\"table\":\"orders\",\"key\":{\"item_id\":2}}\n",
        "{\"id\":\"e7\",\"op\":\"delete\",\"table\":\"orders\",\"key\":{\"item_id\":999}}\n",
        "{\"id\":\"e8\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":4,\"item_name\":\"kiwi\"}}\n"
    );
    std::fs::OpenOptions::new()
        .append(true)
        .open(&data)
        .unwrap()
        .write_all(more.as_bytes())
        .unwrap();
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.duplicates, 1);
    assert_eq!(report.malformed, 2);
    assert_eq!(report.errors.len(), 2);
    assert_eq!(report.errors[0].message.contains("invalid JSON"), true);
    assert_eq!(
        report.outcomes,
        vec![
            ApplyOutcome::Updated,
            ApplyOutcome::Unchanged,
            ApplyOutcome::Deleted,
            ApplyOutcome::Missing,
            ApplyOutcome::Inserted,
        ]
    );
    assert_eq!(report.applied, 5);

    let rows = row_values(&engine, "items");
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0],
        vec![Value::Int(1), Value::Text("apple".into()), Value::Int(6)]
    );
    assert_eq!(
        rows[1],
        vec![Value::Int(3), Value::Text("plum".into()), Value::Int(9)]
    );
    // Missing column on insert uses the table DEFAULT.
    assert_eq!(
        rows[2],
        vec![Value::Int(4), Value::Text("kiwi".into()), Value::Int(0)]
    );

    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(
        saved.token,
        format!(
            "offset:{}",
            prefix.len() + partial.len() + rest.len() + more.len()
        )
    );
    assert!(saved.seen.contains("e8"));
    assert!(!saved.seen.contains("badop"));

    // Strict mode stops on a malformed record, preserves progress before it, and does not apply
    // later records until the bad record is skipped/fixed.
    let strict_append = concat!(
        "{broken\n",
        "{\"id\":\"strict-ok\",\"op\":\"upsert\",\"table\":\"orders\",\"data\":{\"item_id\":5,\"item_name\":\"fig\",\"amount\":1}}\n"
    );
    std::fs::OpenOptions::new()
        .append(true)
        .open(&data)
        .unwrap()
        .write_all(strict_append.as_bytes())
        .unwrap();
    let strict = IngestOptions { strict: true };
    let err = axion_cdc_connectors::ChangeSource::poll(
        &mut source,
        &mut engine,
        &mapping,
        &checkpoint,
        &strict,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        axion_cdc_connectors::ConnectorError::MalformedRecord { .. }
    ));
    // Skipping mode now skips the broken line and applies the following valid record.
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.malformed, 1);
    assert_eq!(report.applied, 1);
    assert_eq!(row_values(&engine, "items").len(), 4);
}

#[test]
fn jsonl_source_checkpoint_engine_reopen_and_truncation_on_os_env() {
    let dir = TempDir::new("jsonl_reopen");
    let data = dir.0.join("events.ndjson");
    let checkpoint = dir.0.join("source.checkpoint");
    let data_dir = dir.0.join("db");
    let mut env = OsEnv::new(data_dir.clone()).unwrap();
    let mut engine = TableEngine::open(&mut env, "reopen").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT DEFAULT 0);")
        .unwrap();
    let mapping = SourceMapping::new("items");
    let mut source = JsonlSource::new(&data);
    std::fs::write(
        &data,
        "{\"id\":\"r1\",\"op\":\"upsert\",\"data\":{\"id\":1,\"name\":\"one\",\"qty\":1}}\n",
    )
    .unwrap();
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.applied, 1);
    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    drop(env);

    // Reopen engine and continue tailing from the persisted source checkpoint.
    let mut env = OsEnv::new(data_dir).unwrap();
    let mut engine = TableEngine::open(&mut env, "reopen").unwrap();
    let mut bytes = std::fs::read(&data).unwrap();
    bytes.extend_from_slice(
        b"{\"id\":\"r2\",\"op\":\"upsert\",\"data\":{\"id\":2,\"name\":\"two\",\"qty\":2}}\n",
    );
    // Replaying r1 with the same id is deduped across reopen.
    bytes.extend_from_slice(
        b"{\"id\":\"r1\",\"op\":\"upsert\",\"data\":{\"id\":1,\"name\":\"changed\",\"qty\":9}}\n",
    );
    std::fs::write(&data, bytes).unwrap();
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.duplicates, 1);
    let rows = row_values(&engine, "items");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][1], Value::Text("one".into()));

    // Truncation/rotation resets the byte offset while keeping dedupe state.
    std::fs::write(
        &data,
        "{\"id\":\"r3\",\"op\":\"upsert\",\"data\":{\"id\":3,\"name\":\"three\",\"qty\":3}}\n",
    )
    .unwrap();
    let report = source.tail(&mut engine, &mapping, &checkpoint).unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(row_values(&engine, "items").len(), 3);
    engine.checkpoint(&mut env).unwrap();
}

#[test]
fn http_poll_source_cursor_resume_dedupe_malformed_and_retry() {
    let dir = TempDir::new("http_poll");
    let checkpoint = dir.0.join("http.checkpoint");
    let mut env = SimEnv::new(7002, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "http_poll").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");

    let calls = Arc::new(Mutex::new(0u32));
    let calls_handler = calls.clone();
    let seen_cursors = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let seen_cursors_handler = seen_cursors.clone();
    let server = TestHttpServer::start(move |req| {
        let cursor = req.headers.get("x-axion-cursor").cloned();
        seen_cursors_handler.lock().unwrap().push(cursor.clone());
        let mut n = calls_handler.lock().unwrap();
        *n += 1;
        let call = *n;
        match call {
            1 => (500, vec![], b"try later".to_vec()),
            2 => {
                assert_eq!(cursor, None);
                (
                    200,
                    vec![("X-Axion-Next-Cursor".to_string(), "c2".to_string())],
                    concat!(
                        "{\"id\":\"h1\",\"op\":\"upsert\",\"data\":{\"id\":1,\"name\":\"a\",\"qty\":1}}\n",
                        "{\"id\":\"h2\",\"op\":\"upsert\",\"data\":{\"id\":2,\"name\":\"b\",\"qty\":2}}\n"
                    )
                    .as_bytes()
                    .to_vec(),
                )
            }
            3 => {
                assert_eq!(cursor.as_deref(), Some("c2"));
                (
                    200,
                    vec![("X-Axion-Next-Cursor".to_string(), "c3".to_string())],
                    concat!(
                        "{\"id\":\"h2\",\"op\":\"upsert\",\"data\":{\"id\":2,\"name\":\"dup\",\"qty\":20}}\n",
                        "broken line\n",
                        "{\"id\":\"h3\",\"op\":\"upsert\",\"data\":{\"id\":3,\"name\":\"c\",\"qty\":3}}\n"
                    )
                    .as_bytes()
                    .to_vec(),
                )
            }
            _ => {
                assert_eq!(cursor.as_deref(), Some("c3"));
                (204, vec![], vec![])
            }
        }
    });

    let endpoint = HttpEndpoint::new(server.addr.to_string(), "/events");
    let mut source = HttpPollSource::new(endpoint)
        .with_header("X-Test", "yes")
        .with_retry(RetryPolicy::new(3, 25, 100));
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(report.token, "c2");
    assert_eq!(source.last_trace().attempts, 2);
    assert_eq!(source.last_trace().delays, vec![25]);
    assert_eq!(source.last_trace().last_status, Some(200));

    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.duplicates, 1);
    assert_eq!(report.malformed, 1);
    assert_eq!(report.token, "c3");
    let rows = row_values(&engine, "items");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1][1], Value::Text("b".into()));

    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 0);
    assert_eq!(report.token, "c3");
    assert_eq!(
        SourceCheckpoint::load(&checkpoint).unwrap().unwrap().token,
        "c3"
    );
    assert_eq!(
        *seen_cursors.lock().unwrap(),
        vec![None, None, Some("c2".into()), Some("c3".into())]
    );
    let requests = server.requests();
    assert!(requests
        .iter()
        .all(|req| req.method == "GET" && req.path == "/events"));
    assert!(requests
        .iter()
        .all(|req| req.headers.get("x-test").map(String::as_str) == Some("yes")));

    // Exhausted HTTP polling retries leave the checkpoint untouched.
    let fail_server = TestHttpServer::start(|_| (503, vec![], b"down".to_vec()));
    let fail_checkpoint = dir.0.join("fail.checkpoint");
    let mut fail_source =
        HttpPollSource::new(HttpEndpoint::new(fail_server.addr.to_string(), "/events"))
            .with_retry(RetryPolicy::new(2, 5, 10));
    let err = fail_source
        .poll(
            &mut engine,
            &mapping,
            &fail_checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(err.to_string().contains("retry exhausted"));
    assert_eq!(fail_source.last_trace().attempts, 2);
    assert_eq!(fail_source.last_trace().delays, vec![5]);
    assert!(!fail_checkpoint.exists());
}

#[test]
fn webhook_sink_retries_dispatcher_checkpoint_and_at_least_once() {
    let dir = TempDir::new("webhook");
    let checkpoint = dir.0.join("dispatch.checkpoint");
    let mut env = SimEnv::new(7003, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "webhook").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2);
             UPDATE items SET qty = 10 WHERE id = 1;",
        )
        .unwrap();

    // Fail the first two webhook attempts, then succeed.
    let mode = Arc::new(Mutex::new(0u32));
    let mode_handler = mode.clone();
    let server = TestHttpServer::start(move |_req| {
        let mut m = mode_handler.lock().unwrap();
        *m += 1;
        if *m <= 2 {
            (500, vec![], b"fail".to_vec())
        } else {
            (200, vec![], b"ok".to_vec())
        }
    });
    let mut sink = WebhookSink::new(HttpEndpoint::new(server.addr.to_string(), "/hook"))
        .with_retry(RetryPolicy::new(4, 10, 100));
    let mut dispatcher = SinkDispatcher::open(&checkpoint, Some("items")).unwrap();
    let report = dispatcher.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 3);
    assert_eq!(report.cursor_before, None);
    assert_eq!(report.cursor_after, engine.cdc_current_cursor().unwrap());
    assert_eq!(sink.last_trace().attempts, 3);
    assert_eq!(sink.last_trace().delays, vec![10, 20]);
    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    let body = std::str::from_utf8(&requests[2].body).unwrap();
    let parsed = parse_json(body).unwrap();
    match parsed {
        JsonValue::Array(events) => {
            let seqs: Vec<i64> = events
                .iter()
                .map(|e| match e.as_object().unwrap().get("seq").unwrap() {
                    JsonValue::Int(v) => *v,
                    _ => panic!("seq not int"),
                })
                .collect();
            assert_eq!(seqs, vec![1, 2, 3]);
        }
        other => panic!("expected array, got {other:?}"),
    }
    assert_eq!(
        axion_cdc_connectors::load_cursor(&checkpoint).unwrap(),
        Some(3)
    );
    assert_eq!(
        requests[2].headers.get("content-type").unwrap(),
        "application/json"
    );

    // No new events -> no webhook call and checkpoint stays put.
    let report = dispatcher.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 0);
    assert_eq!(server.requests().len(), 3);

    // New writes flow from the persisted cursor.
    engine
        .execute_sql("INSERT INTO items VALUES (3, 'c', 3);")
        .unwrap();
    let mut reopened = SinkDispatcher::open(&checkpoint, Some("items")).unwrap();
    assert_eq!(reopened.cursor(), Some(3));
    let report = reopened.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 1);
    assert_eq!(report.cursor_after, 4);
    assert_eq!(server.requests().len(), 4);

    // If the webhook keeps failing, the dispatcher leaves the checkpoint unchanged so a later
    // retry re-delivers the same batch (at-least-once).
    engine
        .execute_sql("INSERT INTO items VALUES (4, 'd', 4);")
        .unwrap();
    let before = reopened.cursor();
    let fail_server = TestHttpServer::start(|_| (503, vec![], b"down".to_vec()));
    let mut fail_sink = WebhookSink::new(HttpEndpoint::new(fail_server.addr.to_string(), "/hook"))
        .with_retry(RetryPolicy::new(2, 7, 20));
    let err = reopened.run_once(&engine, &mut fail_sink).unwrap_err();
    assert!(err.to_string().contains("retry exhausted"));
    assert_eq!(fail_sink.last_trace().attempts, 2);
    assert_eq!(fail_sink.last_trace().delays, vec![7]);
    assert_eq!(reopened.cursor(), before);
    assert_eq!(
        axion_cdc_connectors::load_cursor(&checkpoint).unwrap(),
        before
    );
    assert_eq!(fail_server.requests().len(), 2);
    let report = reopened.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 1);
    assert_eq!(report.cursor_after, 5);
    assert_eq!(server.requests().len(), 5);

    // Non-retryable 4xx fails immediately without retrying.
    let bad_server = TestHttpServer::start(|_| (400, vec![], b"bad request".to_vec()));
    engine
        .execute_sql("INSERT INTO items VALUES (5, 'e', 5);")
        .unwrap();
    let mut bad_sink = WebhookSink::new(HttpEndpoint::new(bad_server.addr.to_string(), "/hook"))
        .with_retry(RetryPolicy::new(3, 5, 20));
    let err = reopened.run_once(&engine, &mut bad_sink).unwrap_err();
    assert!(err.to_string().contains("HTTP status 400"));
    assert_eq!(bad_sink.last_trace().attempts, 1);
    assert_eq!(bad_server.requests().len(), 1);
    assert_eq!(reopened.cursor(), Some(5));
}

#[test]
fn rotating_jsonl_sink_rotation_resume_and_dispatch() {
    let dir = TempDir::new("rotating_sink");
    let sink_dir = dir.0.join("sink");
    let checkpoint = dir.0.join("dispatch.checkpoint");
    let mut env = SimEnv::new(7004, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "rotating").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql("INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4);")
        .unwrap();

    let config = RotatingJsonlSinkConfig::new(&sink_dir, "changes")
        .with_max_events(2)
        .with_max_bytes(10_000);
    let mut sink = RotatingJsonlSink::open(config.clone()).unwrap();
    let mut dispatcher = SinkDispatcher::open(&checkpoint, Some("items")).unwrap();
    let report = dispatcher.run_pending(&engine, &mut sink, 10).unwrap();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].delivered, 4);
    assert_eq!(sink.current_segment(), 1);
    assert_eq!(sink.state().events, 2);

    let seg0 = std::fs::read_to_string(sink_dir.join("changes-000000.jsonl")).unwrap();
    let seg1 = std::fs::read_to_string(sink_dir.join("changes-000001.jsonl")).unwrap();
    assert_eq!(seg0.lines().count(), 2);
    assert_eq!(seg1.lines().count(), 2);
    let lines: Vec<&str> = seg0.lines().chain(seg1.lines()).collect();
    let seqs: Vec<i64> = lines
        .iter()
        .map(|line| {
            let value = parse_json(line).unwrap();
            match value.as_object().unwrap().get("seq").unwrap() {
                JsonValue::Int(v) => *v,
                _ => panic!("missing seq"),
            }
        })
        .collect();
    assert_eq!(seqs, vec![1, 2, 3, 4]);

    // Reopen sink and dispatcher: append new events to a fresh rotated segment.
    drop(sink);
    engine
        .execute_sql("INSERT INTO items VALUES (5, 'e', 5), (6, 'f', 6);")
        .unwrap();
    let mut sink = RotatingJsonlSink::open(config).unwrap();
    assert_eq!(sink.current_segment(), 1);
    assert_eq!(sink.state().events, 2);
    let mut dispatcher = SinkDispatcher::open(&checkpoint, Some("items")).unwrap();
    let report = dispatcher.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 2);
    assert_eq!(sink.current_segment(), 2);
    assert_eq!(
        std::fs::read_to_string(sink_dir.join("changes-000002.jsonl"))
            .unwrap()
            .lines()
            .count(),
        2
    );
    let state =
        parse_json(&std::fs::read_to_string(sink_dir.join("changes.state")).unwrap()).unwrap();
    match state.as_object().unwrap().get("segment").unwrap() {
        JsonValue::Int(v) => assert_eq!(*v, 2),
        other => panic!("bad segment {other:?}"),
    }

    // Byte-size rotation also splits large lines; existing MemorySink/JsonlSink still work with
    // the dispatcher via the shared ChangeSink trait.
    let bytes_dir = dir.0.join("byte_sink");
    let mut byte_sink = RotatingJsonlSink::open(
        RotatingJsonlSinkConfig::new(&bytes_dir, "bytes").with_max_bytes(160),
    )
    .unwrap();
    let all_events = engine.changes_since(None, None, None).unwrap().events;
    byte_sink.emit(&all_events).unwrap();
    assert!(byte_sink.current_segment() > 0);

    let mut jsonl = JsonlSink::new(Vec::new());
    let mut memory_dispatcher =
        SinkDispatcher::open(dir.0.join("memory.checkpoint"), None).unwrap();
    let report = memory_dispatcher.run_once(&engine, &mut jsonl).unwrap();
    assert_eq!(report.delivered, all_events.len());
    assert_eq!(
        String::from_utf8(jsonl.into_inner())
            .unwrap()
            .lines()
            .count(),
        all_events.len()
    );

    let mut memory = MemorySink::new();
    let mut memory_dispatcher =
        SinkDispatcher::open(dir.0.join("memory2.checkpoint"), Some("items")).unwrap();
    memory_dispatcher.run_once(&engine, &mut memory).unwrap();
    assert_eq!(memory.events.len(), all_events.len());
}

#[test]
fn dispatcher_changefeed_filter_and_malformed_state_errors() {
    let dir = TempDir::new("dispatcher_feed");
    let checkpoint = dir.0.join("feed.checkpoint");
    let mut env = SimEnv::new(7005, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "feed").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql(
            "CREATE CHANGEFEED items_feed ON items;
             INSERT INTO items VALUES (1, 'a', 1);
             INSERT INTO other VALUES (1, 'x');
             INSERT INTO items VALUES (2, 'b', 2);",
        )
        .unwrap();
    let mut dispatcher =
        SinkDispatcher::for_changefeed(&engine, &checkpoint, "items_feed").unwrap();
    assert_eq!(dispatcher.table(), Some("items"));
    let mut memory = MemorySink::new();
    let report = dispatcher.run_once(&engine, &mut memory).unwrap();
    assert_eq!(report.delivered, 2);
    assert_eq!(memory.events.len(), 2);
    assert!(memory.events.iter().all(|e| e.table == "items"));
    assert_eq!(memory.events[0].seq, 1);
    assert_eq!(memory.events[1].seq, 3);

    let missing = SinkDispatcher::for_changefeed(&engine, &checkpoint, "nope").unwrap_err();
    assert!(missing.to_string().contains("does not exist"));

    std::fs::write(dir.0.join("bad.checkpoint"), b"{\"cursor\":\"oops\"}").unwrap();
    assert!(SinkDispatcher::open(dir.0.join("bad.checkpoint"), None).is_err());
    std::fs::write(dir.0.join("bad_source.checkpoint"), b"not json").unwrap();
    assert!(SourceCheckpoint::load(&dir.0.join("bad_source.checkpoint")).is_err());

    // Record parsing and JSON edge cases.
    let record =
        parse_source_record(r#"{"id":7,"op":"upsert","row":{"id":1},"token":"t9"}"#).unwrap();
    assert_eq!(record.id.as_deref(), Some("7"));
    assert_eq!(record.cursor.as_deref(), Some("t9"));
    assert!(parse_source_record("{\"op\":\"upsert\"}").is_err());
    assert!(parse_source_record("{\"op\":\"delete\"}").is_err());
    assert!(parse_json("{\"a\":1} trailing").is_err());
    // A manually built duplicate batch is delivered in deterministic order.
    let events = vec![
        ChangeEvent {
            seq: 2,
            table: "items".into(),
            table_id: 1,
            row_key: vec![2],
            new_row_key: None,
            op: ChangeOp::Delete,
            old_row: None,
            new_row: None,
            old_values: BTreeMap::new(),
            new_values: BTreeMap::new(),
        },
        ChangeEvent {
            seq: 1,
            table: "items".into(),
            table_id: 1,
            row_key: vec![1],
            new_row_key: None,
            op: ChangeOp::Insert,
            old_row: None,
            new_row: None,
            old_values: BTreeMap::new(),
            new_values: BTreeMap::new(),
        },
    ];
    let body = events
        .iter()
        .map(ChangeEvent::to_json)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(body.find("\"seq\":2").unwrap() < body.find("\"seq\":1").unwrap());
}
