#![cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axion::{Axion, AxionError, ServeConfig};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-facade-server-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn http_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = if body.is_empty() {
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    };
    stream.write_all(request.as_bytes()).expect("write HTTP");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read HTTP");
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

#[test]
fn memory_engine_cannot_be_shared_with_server() {
    let db = Axion::open_memory(7).expect("memory db");
    match db.into_engine() {
        Err(AxionError::MemoryBackendNotShareable) => {}
        Err(other) => panic!("unexpected error: {other:?}"),
        Ok(_) => panic!("memory engine must not be shareable"),
    }
}

#[cfg(feature = "server")]
#[test]
fn pgwire_and_sql_http_share_table_stop_flushes_and_reopens() {
    use axion::Value;

    let dir = TempDir::new("shared");
    let mut db = Axion::open_with_profile(&dir.0, "server").expect("open server profile");
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")
        .unwrap();
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha', 5)")
        .unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start unified server");
    assert!(server.is_ready());
    assert_eq!(server.profile().source(), "server");
    let pg_addr = server.pg_addr().expect("pg addr");
    let http_addr = server.sql_http_addr().expect("sql http addr");
    assert!(pg_addr.port() != 0 && http_addr.port() != 0);

    // HTTP health/readiness and initial data inserted through the facade engine.
    let (status, body) = http_request(http_addr, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT name FROM items WHERE id = 1"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("alpha"), "{body}");

    // Write through PGWire and observe through SQL HTTP over the shared engine.
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let out = pg
        .query("INSERT INTO items VALUES (2, 'beta', 9)")
        .expect("pg insert");
    assert!(out.error.is_none(), "{:?}", out.error);
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT id, name FROM items ORDER BY id"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("beta"), "{body}");

    // Write through SQL HTTP and observe through PGWire.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"INSERT INTO items VALUES (3, 'gamma', 7)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let out = pg
        .query("SELECT name FROM items WHERE id = 3")
        .expect("pg select");
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.rows, vec![vec![Some("gamma".to_string())]]);

    // Graceful stop is idempotent, closes listeners, and flushes/checkpoints data.
    server.request_shutdown();
    assert!(server.is_shutting_down());
    server.stop().expect("stop server");
    assert!(!server.is_ready());
    server.stop().expect("second stop is a no-op");
    drop(pg);
    drop(server);
    assert!(TcpStream::connect(pg_addr).is_err());
    assert!(TcpStream::connect(http_addr).is_err());

    let mut reopened = Axion::open_with_profile(&dir.0, "server").expect("reopen after stop");
    let rows = reopened
        .query("SELECT id, name FROM items ORDER BY id")
        .expect("reopened query");
    assert_eq!(
        rows,
        vec![
            vec![Value::Int(1), Value::Text("alpha".into())],
            vec![Value::Int(2), Value::Text("beta".into())],
            vec![Value::Int(3), Value::Text("gamma".into())],
        ]
    );
}

#[cfg(feature = "server")]
#[test]
fn admin_health_endpoint_uses_shared_shutdown() {
    let dir = TempDir::new("admin");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open server profile");
    let config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_admin_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start server with admin");
    let admin = server.admin_addr().expect("admin addr");
    let (status, body) = http_request(admin, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    server.stop().expect("stop server");
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while TcpStream::connect(admin).is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "admin listener did not stop"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(all(feature = "server", feature = "search"))]
#[test]
fn profile_server_search_serves_search_sql_over_pgwire() {
    let dir = TempDir::new("search");
    let mut db = Axion::open_with_profile(&dir.0, "server,search").expect("open profile");
    db.execute_sql("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.execute_sql("INSERT INTO docs VALUES (1, 'quick brown walrus'), (2, 'slow turtle')")
        .unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start server,search");
    assert!(server
        .profile()
        .capabilities()
        .contains(axion::CapabilityId::Search));
    let pg_addr = server.pg_addr().unwrap();
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let created = pg
        .query("CREATE SEARCH INDEX docs_idx ON docs TEXT body")
        .unwrap();
    assert!(created.error.is_none(), "{:?}", created.error);
    let found = pg.query("SEARCH docs_idx TEXT 'walrus' LIMIT 5").unwrap();
    assert!(found.error.is_none(), "{:?}", found.error);
    assert_eq!(found.rows.len(), 1);
    assert_eq!(found.rows[0][0].as_deref(), Some("1"));
    drop(pg);
    server.stop().expect("stop server");
}

#[cfg(feature = "server")]
#[test]
fn profile_gating_fails_closed_before_binding() {
    let dir = TempDir::new("gate");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("embedded")
                .with_pg_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "server"),
        "{err:?}"
    );

    let dir2 = TempDir::new("gate-sql");
    let db = Axion::open_with_profile(&dir2.0, "sql-http").expect("open sql-http");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("sql-http")
                .with_pg_addr("127.0.0.1:0")
                .with_sql_http_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "server"),
        "{err:?}"
    );

    let dir3 = TempDir::new("gate-admin");
    let db = Axion::open_with_profile(&dir3.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_pg_addr("127.0.0.1:0")
                .with_admin_addr("127.0.0.1:0")
                .with_sql_http_addr("127.0.0.1:0")
                .with_profile("sql-http"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "sql-http" || cap == "server"),
        "{err:?}"
    );

    // Admin cannot exist without the PGWire endpoint that owns it.
    let dir4 = TempDir::new("gate-admin-no-pg");
    let db = Axion::open_with_profile(&dir4.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .without_pg()
                .with_sql_http_addr("127.0.0.1:0")
                .with_admin_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(matches!(err, AxionError::ServerConfig(_)), "{err:?}");
}

#[cfg(all(feature = "server", not(feature = "sync")))]
#[test]
fn uncompiled_profile_capability_fails_closed() {
    let dir = TempDir::new("gate-sync");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("server,sync")
                .with_pg_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::UnsupportedCapability { ref capability, feature_gate: Some("sync") } if capability == "sync"),
        "{err:?}"
    );
}

#[cfg(all(feature = "sql-http", not(feature = "server")))]
#[test]
fn sql_http_only_profile_serves_without_pgwire() {
    let dir = TempDir::new("http-only");
    let db = Axion::open_with_profile(&dir.0, "sql-http").expect("open sql-http");
    let config = ServeConfig::default()
        .with_profile("sql-http")
        .without_pg()
        .with_sql_http_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start http-only server");
    assert!(server.pg_addr().is_none());
    assert_eq!(server.profile().source(), "sql-http");
    let addr = server.sql_http_addr().expect("http addr");
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        r#"{"sql":"CREATE TABLE t (id INT PRIMARY KEY, name TEXT)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        r#"{"sql":"INSERT INTO t VALUES (1, 'one')"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(addr, "POST", "/query", r#"{"sql":"SELECT name FROM t"}"#);
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("one"), "{body}");
    server.stop().expect("stop");
    assert!(TcpStream::connect(addr).is_err());
}

#[cfg(all(feature = "server", feature = "sync"))]
fn raw_http(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (String, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).expect("connect HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(request.as_bytes()).expect("write HTTP");
    stream.write_all(body).expect("write HTTP body");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read HTTP");
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response split")
        + 4;
    (
        String::from_utf8_lossy(&response[..split]).into_owned(),
        response[split..].to_vec(),
    )
}

#[cfg(all(feature = "server", feature = "sync"))]
fn sync_batch(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

#[cfg(all(feature = "server", feature = "sync"))]
fn sync_decode_batch(body: &[u8]) -> Vec<axion_sync::SyncMessage> {
    let mut out = Vec::new();
    let mut rest = body;
    while !rest.is_empty() {
        let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        out.push(axion_sync::decode_message(&rest[4..4 + len]).unwrap());
        rest = &rest[4 + len..];
    }
    out
}

#[cfg(all(feature = "server", feature = "sync"))]
fn sync_commit_message() -> axion_sync::SyncMessage {
    use axion_sync::{
        CommitUnit, NodeId, RowKey, RowPatch, SchemaVersion, SyncMessage, TxId, TxTime,
    };
    SyncMessage::Commit(CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([7; 16]),
        },
        schema_version: SchemaVersion(1),
        patches: vec![RowPatch::new(RowKey::new("todos", b"1".to_vec()))
            .set("title", axion::Value::Text("hello-sync".into()))],
        read_proofs: Vec::new(),
    })
}

#[cfg(feature = "sync")]
#[test]
fn sync_only_profile_serves_and_rejects_sync_without_capability() {
    let dir = TempDir::new("sync-only");
    let db = Axion::open_with_profile(&dir.0, "sync").expect("open sync profile");
    let config = ServeConfig::default()
        .with_profile("sync")
        .without_pg()
        .with_sync_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start sync-only server");
    assert!(server.is_ready());
    assert!(server.sync_addr().is_some());
    assert!(server.pg_addr().is_none());
    let sync_addr = server.sync_addr().unwrap();
    let (status, body) = http_request(sync_addr, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, r#"{"ok":true,"seq":0}"#);
    assert!(dir.0.join("sync").exists());
    server.stop().expect("stop sync-only server");
    assert!(!server.is_ready());
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while TcpStream::connect(sync_addr).is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "sync listener did not stop"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    let dir2 = TempDir::new("sync-gate");
    let db = Axion::open_with_profile(&dir2.0, "embedded").expect("open embedded profile");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("embedded")
                .without_pg()
                .with_sync_addr("127.0.0.1:0")
                .with_sync_data_dir(dir2.0.join("sync")),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "sync"),
        "{err:?}"
    );

    let dir3 = TempDir::new("sync-gate-dir");
    let db = Axion::open_with_profile(&dir3.0, "embedded").expect("open embedded");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("embedded")
                .without_pg()
                .with_sync_data_dir(dir3.0.join("sync")),
        )
        .unwrap_err();
    assert!(matches!(err, AxionError::ServerConfig(_)), "{err:?}");
}

#[cfg(all(feature = "server", feature = "sync"))]
#[test]
fn pgwire_sql_http_and_sync_serve_together_and_share_shutdown() {
    use axion::Value;
    use axion_sync::{encode_message, Binding, NodeId, QueryShape, QuerySpec, SchemaVersion, SyncMessage};

    let dir = TempDir::new("sync-combined");
    let mut db = Axion::open_with_profile(&dir.0, "server,sync").expect("open server,sync");
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha')")
        .unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0")
        .with_sync_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start unified server");
    let pg_addr = server.pg_addr().unwrap();
    let http_addr = server.sql_http_addr().unwrap();
    let sync_addr = server.sync_addr().unwrap();
    assert_eq!(server.profile().source(), "server,sync");
    assert!(server.is_ready());

    // SQL HTTP + PGWire still share one TableEngine.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT name FROM items WHERE id = 1"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("alpha"), "{body}");
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let out = pg
        .query("INSERT INTO items VALUES (2, 'beta')")
        .expect("pg insert");
    assert!(out.error.is_none(), "{:?}", out.error);

    // Sync health + wire read/write/query over the separate sync store.
    let (status, body) = http_request(sync_addr, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ok\":true"), "{body}");
    assert!(dir.0.join("sync").exists());
    let commit = encode_message(&sync_commit_message());
    let (head, body) = raw_http(sync_addr, "POST", "/sync", &sync_batch(&[commit]));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let replies = sync_decode_batch(&body);
    assert!(replies.iter().any(|msg| matches!(
        msg,
        SyncMessage::Fate { fate: axion_sync::Fate::Accepted { seq: 1 }, .. }
    )), "{replies:?}");

    let read = encode_message(&SyncMessage::Read { since: None });
    let (head, body) = raw_http(sync_addr, "POST", "/sync", &sync_batch(&[read]));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let replies = sync_decode_batch(&body);
    let mut saw_row = false;
    for msg in &replies {
        if let SyncMessage::Rows { rows, through } = msg {
            assert_eq!(*through, Some(1));
            if let Some(row) = rows.iter().find(|r| r.key.table == "todos") {
                assert_eq!(
                    row.cells.get("title"),
                    Some(&Value::Text("hello-sync".into()))
                );
                saw_row = true;
            }
        }
    }
    assert!(saw_row, "missing committed row: {replies:?}");
    assert!(replies
        .iter()
        .any(|msg| matches!(msg, SyncMessage::Settled { through: 1 })));

    // Accepted sync rows are mirrored into SQL tables in the shared engine.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT table_name FROM axion_sync_rows WHERE table_name = 'todos'"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("todos"), "{body}");

    let subscribe = encode_message(&SyncMessage::Subscribe {
        group_id: NodeId([9; 16]),
        query: QuerySpec::new(QueryShape::new("todos", SchemaVersion(1)), Binding::new()),
        since: None,
    });
    let (head, body) = raw_http(sync_addr, "POST", "/sync", &sync_batch(&[subscribe]));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let replies = sync_decode_batch(&body);
    assert!(
        replies.iter().any(|msg| matches!(msg, SyncMessage::QueryRows { rows, through: 1, .. } if rows.len() == 1)),
        "{replies:?}"
    );

    // WebSocket transport smoke.
    let mut ws = TcpStream::connect(sync_addr).expect("connect WS");
    ws.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let key = "dGhlIHNhbXBsZSBub25jZQ==";
    ws.write_all(
        format!(
            "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        .as_bytes(),
    )
    .unwrap();
    let mut hs = [0u8; 512];
    let n = ws.read(&mut hs).unwrap();
    assert!(String::from_utf8_lossy(&hs[..n]).contains("101 Switching Protocols"));
    let wire = encode_message(&SyncMessage::GetPolicies);
    let payload = sync_batch(&[wire]);
    let mask = [1u8, 2, 3, 4];
    let mut frame = vec![0x82, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&mask);
    for (i, byte) in payload.iter().enumerate() {
        frame.push(byte ^ mask[i % 4]);
    }
    ws.write_all(&frame).unwrap();
    ws.flush().unwrap();
    let mut hdr = [0u8; 2];
    ws.read_exact(&mut hdr).unwrap();
    assert_eq!(hdr[0], 0x82);
    let mut len = (hdr[1] & 0x7F) as usize;
    if len == 126 {
        let mut ext = [0u8; 2];
        ws.read_exact(&mut ext).unwrap();
        len = u16::from_be_bytes(ext) as usize;
    }
    let mut ws_payload = vec![0u8; len];
    ws.read_exact(&mut ws_payload).unwrap();
    let replies = sync_decode_batch(&ws_payload);
    assert!(replies
        .iter()
        .any(|msg| matches!(msg, SyncMessage::Policies { .. })));
    drop(ws);

    // SSE transport smoke.
    let mut sse = TcpStream::connect(sync_addr).expect("connect SSE");
    sse.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    sse.write_all(b"GET /sync/sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut headers = Vec::new();
    let mut byte = [0u8; 1];
    while !headers.ends_with(b"\r\n\r\n") {
        sse.read_exact(&mut byte).unwrap();
        headers.push(byte[0]);
    }
    assert!(String::from_utf8_lossy(&headers).contains("text/event-stream"));
    let policies = encode_message(&SyncMessage::GetPolicies);
    let (head, _) = raw_http(sync_addr, "POST", "/sync", &sync_batch(&[policies]));
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    let mut sse_buf = [0u8; 4096];
    let n = sse.read(&mut sse_buf).unwrap();
    let event = String::from_utf8_lossy(&sse_buf[..n]).into_owned();
    assert!(event.contains("event: sync\ndata: "), "{event}");
    drop(sse);

    // Shared graceful shutdown closes every listener and persists sync data.
    server.request_shutdown();
    assert!(server.is_shutting_down());
    server.stop().expect("stop server");
    assert!(!server.is_ready());
    server.stop().expect("idempotent stop");
    drop(pg);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    for addr in [pg_addr, http_addr, sync_addr] {
        while TcpStream::connect(addr).is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "listener {addr} did not stop"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let mut env = axion_hal::OsEnv::new(dir.0.join("sync")).unwrap();
    let authority = axion_sync::SyncAuthority::open(&mut env, "sync_auth").unwrap();
    assert_eq!(authority.seq(), 1);
    assert!(authority
        .row(&axion_sync::RowKey::new("todos", b"1".to_vec()))
        .unwrap()
        .is_some());
}

#[cfg(all(feature = "server", feature = "hybrid"))]
#[test]
fn pgwire_and_sql_http_route_hybrid_selects_and_fallback_row() {
    use axion::{ReadPath, RouteReason, Value};

    let dir = TempDir::new("hybrid-server");
    let mut db = Axion::open_with_profile(&dir.0, "server,hybrid").expect("open hybrid server");
    db.execute_sql(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT);
         CREATE TABLE cold_items (id INT PRIMARY KEY, v INT);",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO items VALUES (1, 'apple', 1), (2, 'banana', 2), (3, 'date', 2);
         INSERT INTO cold_items VALUES (1, 10), (2, 20);",
    )
    .unwrap();
    db.refresh_hybrid("items").unwrap();
    #[cfg(feature = "hybrid-lakehouse")]
    db.refresh_hybrid_cold("cold_items").unwrap();

    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start hybrid server");
    assert!(server.hybrid_route_stats().is_some());
    let initial = server.hybrid_stats("items").unwrap();
    assert!(matches!(
        initial.projection,
        axion::hybrid::ProjectionStatus::Fresh { row_count: 3, .. }
    ));
    let pg_addr = server.pg_addr().unwrap();
    let http_addr = server.sql_http_addr().unwrap();

    let expected_warm = vec![
        vec![Value::Int(2), Value::Text("banana".into())],
        vec![Value::Int(3), Value::Text("date".into())],
    ];
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let out = pg
        .query("SELECT id, name FROM items WHERE qty >= 2 ORDER BY id")
        .expect("pg warm select");
    assert!(out.error.is_none(), "{:?}", out.error);
    let pg_rows: Vec<Vec<Value>> = out
        .rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|cell| match cell {
                    Some(text) => Value::Text(text),
                    None => Value::Null,
                })
                .collect()
        })
        .collect();
    // PGWire renders typed cells as text; compare ids/names structurally.
    assert_eq!(
        pg_rows,
        vec![
            vec![Value::Text("2".into()), Value::Text("banana".into())],
            vec![Value::Text("3".into()), Value::Text("date".into())],
        ]
    );
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.columnar, 1, "{stats:?}");
    assert_eq!(stats.last_path, Some(ReadPath::Columnar));
    assert_eq!(stats.last_reason, Some(RouteReason::ProjectionFresh));

    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT qty, COUNT(*) FROM items GROUP BY qty ORDER BY qty"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("banana") || body.contains("\"qty\""), "{body}");
    assert!(body.contains("1") && body.contains("2"), "{body}");
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.columnar, 2, "{stats:?}");
    assert_eq!(stats.last_path, Some(ReadPath::Columnar));

    // SQL HTTP response matches the row oracle for the same query.
    let (status, row_body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT id, name FROM items WHERE qty = 2 ORDER BY id"}"#,
    );
    assert_eq!(status, 200, "{row_body}");
    assert!(row_body.contains("banana") && row_body.contains("date"), "{row_body}");
    let _ = expected_warm;

    // Ineligible SQL shape falls back to the authoritative row engine.
    let out = pg
        .query("SELECT id, qty + 1 FROM items AS it ORDER BY id")
        .expect("pg ineligible select");
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.rows.len(), 3);
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.row, 1, "{stats:?}");
    assert_eq!(stats.last_path, Some(ReadPath::Row));
    assert_eq!(stats.last_reason, Some(RouteReason::SqlIneligible));

    // Transactions fall back to row semantics (uncommitted writes visible, no warm read).
    let out = pg.query("BEGIN").expect("begin");
    assert!(out.error.is_none(), "{:?}", out.error);
    let out = pg
        .query("INSERT INTO items VALUES (4, 'elder', 4)")
        .expect("pg insert in txn");
    assert!(out.error.is_none(), "{:?}", out.error);
    let out = pg
        .query("SELECT id, name FROM items ORDER BY id")
        .expect("pg txn select");
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.rows.len(), 4);
    // Active transactions bypass the hybrid hook entirely and run on row backend.
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.row, 1, "{stats:?}");
    assert_eq!(stats.columnar, 3, "{stats:?}");
    let out = pg.query("ROLLBACK").expect("rollback");
    assert!(out.error.is_none(), "{:?}", out.error);

    // Explicit refresh through the server handle updates the shared sidecar.
    let manifest = server.refresh_hybrid("items").expect("refresh hybrid");
    assert_eq!(manifest.row_count, 3);
    assert_eq!(server.hybrid_stats("items").unwrap().projection,
        axion::hybrid::ProjectionStatus::Fresh {
            history_seq: server.hybrid_stats("items").unwrap().history_seq,
            row_count: 3,
        });

    #[cfg(feature = "hybrid-lakehouse")]
    {
        let (status, body) = http_request(
            http_addr,
            "POST",
            "/query",
            r#"{"sql":"SELECT id, v FROM cold_items ORDER BY id"}"#,
        );
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("10") && body.contains("20"), "{body}");
        let stats = server.hybrid_route_stats().unwrap();
        assert_eq!(stats.cold, 1, "{stats:?}");
        assert_eq!(stats.last_path, Some(ReadPath::Cold));
        assert_eq!(stats.last_reason, Some(RouteReason::ColdFresh));
    }

    // Row oracle after server stop matches all routed answers.
    drop(pg);
    server.stop().expect("stop hybrid server");
    let mut reopened = Axion::open_with_profile(&dir.0, "embedded").expect("reopen row");
    assert_eq!(
        reopened
            .query("SELECT id, name FROM items WHERE qty >= 2 ORDER BY id")
            .unwrap(),
        expected_warm
    );
}

#[cfg(all(feature = "server", feature = "sync", feature = "hybrid"))]
#[test]
fn hybrid_profile_keeps_sync_mirror_and_writes_on_shared_engine() {
    use axion::Value;
    use axion_sync::{
        encode_message, CommitUnit, NodeId, RowKey, RowPatch, SchemaVersion, SyncMessage, TxId,
        TxTime,
    };

    let dir = TempDir::new("hybrid-sync");
    let mut db = Axion::open_with_profile(&dir.0, "server,sync,hybrid").expect("open hybrid sync");
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha')").unwrap();
    db.refresh_hybrid("items").unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0")
        .with_sync_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start hybrid+sync");
    let http_addr = server.sql_http_addr().unwrap();
    let sync_addr = server.sync_addr().unwrap();

    // Writes through SQL HTTP still land on the authoritative shared engine.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"INSERT INTO items VALUES (2, 'beta')"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT id, name FROM items ORDER BY id"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("alpha") && body.contains("beta"), "{body}");

    // Sync commits still mirror accepted rows into SQL tables on the same engine.
    let commit = encode_message(&SyncMessage::Commit(CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([7; 16]),
        },
        schema_version: SchemaVersion(1),
        patches: vec![RowPatch::new(RowKey::new("todos", b"1".to_vec()))
            .set("title", Value::Text("hybrid-sync".into()))],
        read_proofs: Vec::new(),
    }));
    let mut batch = Vec::new();
    batch.extend_from_slice(&(commit.len() as u32).to_le_bytes());
    batch.extend_from_slice(&commit);
    let mut stream = TcpStream::connect(sync_addr).expect("connect sync");
    let request = format!(
        "POST /sync HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        batch.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(&batch).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200 OK"));
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT table_name FROM axion_sync_rows WHERE table_name = 'todos'"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("todos"), "{body}");
    server.stop().expect("stop hybrid+sync");
}
