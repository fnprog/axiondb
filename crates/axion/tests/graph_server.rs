#![cfg(all(feature = "graph", feature = "server"))]

use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axion::{Axion, ServeConfig, Value};
use axion_pgwire::{PgAuthConfig, PgClient, PgRole};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-graph-server-{label}-{}-{id}",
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

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, String) {
    use std::io::{Read, Write};
    let mut stream = TcpStream::connect(addr).expect("connect HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut headers = format!("Host: localhost\r\nConnection: close\r\n");
    if let Some(token) = token {
        headers.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    let request = if body.is_empty() {
        format!("{method} {path} HTTP/1.1\r\n{headers}\r\n")
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    stream.write_all(request.as_bytes()).expect("write HTTP");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read HTTP");
    let text = String::from_utf8(response).expect("UTF-8 HTTP response");
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP split");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status");
    (status, body.to_string())
}

fn seed(db: &mut Axion) {
    db.execute_graph_sql(
        "CREATE NODE 1 :Person {name: 'Alice'}; CREATE NODE 2 :Person {name: 'Bob'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2",
    )
    .expect("seed graph");
}

#[test]
fn pgwire_and_http_graph_sql_roundtrip_persist_and_reopen() {
    let dir = TempDir::new("roundtrip");
    let mut db = Axion::open_with_profile(&dir.0, "server,graph").expect("open");
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha')")
        .unwrap();
    seed(&mut db);

    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start server");
    let pg_addr = server.pg_addr().unwrap();
    let http_addr = server.sql_http_addr().unwrap();

    let mut pg = PgClient::connect(
        TcpStream::connect(pg_addr).unwrap(),
        "axion",
        "axion",
        false,
    )
    .expect("pg connect");
    let normal = pg.query("SELECT name FROM items WHERE id = 1").unwrap();
    assert!(normal.error.is_none(), "{:?}", normal.error);
    assert_eq!(normal.rows, vec![vec![Some("alpha".to_string())]]);

    let graph = pg
        .query("MATCH (p:Person) RETURN p.name AS n ORDER BY n")
        .unwrap();
    assert!(graph.error.is_none(), "{:?}", graph.error);
    assert_eq!(
        graph.rows,
        vec![
            vec![Some("Alice".to_string())],
            vec![Some("Bob".to_string())],
        ]
    );
    let create = pg
        .query("CREATE NODE 3 :Person {name: 'Cara'}")
        .unwrap();
    assert!(create.error.is_none(), "{:?}", create.error);
    assert_eq!(
        create.rows,
        vec![vec![Some("CREATE_NODE".to_string()), Some("3".to_string())]]
    );

    // Multi-call graph transaction over PGWire.
    let begin = pg.query("BEGIN GRAPH").unwrap();
    assert!(begin.error.is_none(), "{:?} cols={:?} rows={:?}", begin.error, begin.columns, begin.rows);
    let made = pg.query("CREATE NODE 4 :Person").unwrap();
    assert!(made.error.is_none(), "{:?}", made.error);
    let rollback = pg.query("ROLLBACK").unwrap();
    assert!(rollback.error.is_none(), "{:?}", rollback.error);
    assert!(pg
        .query("MATCH (p:Person {name: 'Dana'}) RETURN p")
        .unwrap()
        .rows
        .is_empty());
    assert!(pg.query("BEGIN GRAPH").unwrap().error.is_none());
    assert!(pg.query("CREATE NODE 5 :Person {name: 'Eve'}").unwrap().error.is_none());
    assert!(pg.query("COMMIT").unwrap().error.is_none());
    let count = pg
        .query("MATCH (p:Person) RETURN count(*) AS c")
        .unwrap();
    assert_eq!(count.rows, vec![vec![Some("4".to_string())]]);

    // SQL HTTP /query dispatches graph SQL and /graph/query is an explicit route.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"MATCH (p:Person {name: 'Alice'}) RETURN p.name AS n"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("Alice"), "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/graph/query",
        None,
        r#"{"sql":"MATCH (p:Person) RETURN count(*) AS c"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("4"), "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"CREATE NODE 6 :Person {name: 'Frank'}"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("CREATE_NODE"), "{body}");
    // Normal SQL still works on the same HTTP route.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"SELECT name FROM items WHERE id = 1"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("alpha"), "{body}");

    server.stop().expect("stop server");
    drop(server);

    let reopened = Axion::open_with_profile(&dir.0, "graph").expect("reopen graph sidecar");
    // 1, 2, 3, 5, 6 persisted; 4 rolled back.
    assert_eq!(reopened.graph().unwrap().node_count(), 5);
    assert!(reopened.graph().unwrap().contains_node(&axion::graph::GraphId::Int(6)));
    assert!(!reopened.graph().unwrap().contains_node(&axion::graph::GraphId::Int(4)));
}

#[test]
fn pgwire_graph_rbac_rls_and_read_only_config() {
    let dir = TempDir::new("rbac");
    let mut db = Axion::open_with_profile(&dir.0, "server,graph").expect("open");
    seed(&mut db);
    let mut config = ServeConfig::default().with_pg_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    config.pg.auth = Some(
        PgAuthConfig::new()
            .with_user_role("reader", "pw", PgRole::ReadOnly)
            .with_user_role("writer", "pw", PgRole::ReadWrite)
            .with_user_role("rlsuser", "pw", PgRole::ReadWrite),
    );
    config
        .pg
        .add_row_policy("rlsuser", "items", "tenant", Value::Text("t1".into()));
    let mut server = db.serve(config).expect("start rbac server");
    let addr = server.pg_addr().unwrap();

    let mut reader = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axion",
        Some("pw"),
        false,
    )
    .expect("reader connect");
    let read = reader
        .query("MATCH (p:Person) RETURN p.name AS n ORDER BY n")
        .unwrap();
    assert!(read.error.is_none(), "{:?}", read.error);
    assert_eq!(read.rows.len(), 2);
    let denied = reader.query("CREATE NODE 9 :Person").unwrap();
    assert!(denied.error.is_some(), "read_only role must be denied graph write");
    let denied_msg = format!("{:?}", denied.error);
    assert!(denied_msg.contains("permission denied"), "{denied_msg}");

    let mut writer = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axion",
        Some("pw"),
        false,
    )
    .expect("writer connect");
    let created = writer.query("CREATE NODE 9 :Person").unwrap();
    assert!(created.error.is_none(), "{:?}", created.error);

    let mut rls = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "rlsuser",
        "axion",
        Some("pw"),
        false,
    )
    .expect("rls connect");
    let denied = rls.query("MATCH (p:Person) RETURN p").unwrap();
    assert!(denied.error.is_some(), "RLS-configured user must fail closed on graph SQL");
    let denied_msg = format!("{:?}", denied.error);
    assert!(denied_msg.contains("permission denied"), "{denied_msg}");

    drop(reader);
    drop(writer);
    drop(rls);
    server.stop().expect("stop rbac server");

    // Static read_only server config: graph reads allowed, graph writes denied.
    let dir2 = TempDir::new("readonly");
    let mut db = Axion::open_with_profile(&dir2.0, "server,graph").expect("open");
    seed(&mut db);
    let mut config = ServeConfig::default().with_pg_addr("127.0.0.1:0");
    config.pg.read_only = true;
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start read-only server");
    let addr = server.pg_addr().unwrap();
    let mut pg = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "axion",
        "axion",
        false,
    )
    .expect("pg connect");
    let read = pg.query("MATCH (p:Person) RETURN count(*) AS c").unwrap();
    assert!(read.error.is_none(), "{:?}", read.error);
    let write = pg.query("CREATE NODE 3 :Person").unwrap();
    assert!(write.error.is_some());
    let msg = format!("{:?}", write.error);
    assert!(msg.contains("read-only") || msg.contains("permission denied"), "{msg}");
    drop(pg);
    server.stop().expect("stop readonly server");
}

#[test]
fn sql_http_graph_auth_read_only_and_disabled_fail_closed() {
    let dir = TempDir::new("httpgraph");
    let mut db = Axion::open_with_profile(&dir.0, "server,graph").expect("open");
    seed(&mut db);
    let mut config = ServeConfig::default()
        .without_pg()
        .with_sql_http_addr("127.0.0.1:0");
    config.sql_http.auth_token = Some("tok".into());
    config.sql_http.read_only = true;
    let mut server = db.serve(config).expect("start http server");
    let addr = server.sql_http_addr().unwrap();

    let (status, _) = http_request(
        addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"MATCH (p:Person) RETURN p"}"#,
    );
    assert_eq!(status, 401);
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        Some("tok"),
        r#"{"sql":"MATCH (p:Person) RETURN p.name AS n ORDER BY n"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("Alice"), "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        Some("tok"),
        r#"{"sql":"CREATE NODE 9 :Person"}"#,
    );
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("42501"), "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/graph/query",
        Some("tok"),
        r#"{"sql":"MATCH (p:Person) RETURN count(*) AS c"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("2"), "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/graph/query",
        None,
        r#"{"sql":"MATCH (p:Person) RETURN p"}"#,
    );
    assert_eq!(status, 401, "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/graph/query",
        Some("tok"),
        r#"{"sql":"SELECT 1"}"#,
    );
    assert_eq!(status, 400, "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/graph/query",
        Some("tok"),
        r#"{"sql":"CREATE NODE 9 :Person"}"#,
    );
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("42501"), "{body}");
    server.stop().expect("stop http server");

    // Graph disabled: `/graph/query` fails closed and graph SQL never reaches graph backend.
    let dir2 = TempDir::new("nograph");
    let db = Axion::open_with_profile(&dir2.0, "server").expect("open server only");
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start server without graph");
    let http_addr = server.sql_http_addr().unwrap();
    let pg_addr = server.pg_addr().unwrap();
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/graph/query",
        None,
        r#"{"sql":"MATCH (p) RETURN p"}"#,
    );
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("graph capability is not enabled"), "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"MATCH (p) RETURN p"}"#,
    );
    assert_eq!(status, 400, "{body}");
    let mut pg = PgClient::connect(
        TcpStream::connect(pg_addr).unwrap(),
        "axion",
        "axion",
        false,
    )
    .expect("pg connect");
    let out = pg.query("CREATE NODE 1 :Person").unwrap();
    assert!(out.error.is_some(), "graph SQL must fail when graph is not enabled");
    drop(pg);
    server.stop().expect("stop no-graph server");
}
