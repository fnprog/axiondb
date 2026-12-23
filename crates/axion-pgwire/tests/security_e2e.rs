use std::collections::BTreeMap;
use std::io;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{
    load_client_tls_config, load_tls_config, PgAuthConfig, PgClient, PgRole, PgServer,
    PgServerConfig,
};
use axion_schema::{TableEngine, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axiondb_pgwire_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn test_pgwire_scram_auth_tcp() {
    let dir = temp_dir("scram");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "scram_db").unwrap()));
    let config = PgServerConfig {
        auth: Some(PgAuthConfig::new().with_user("alice", "s3cret")),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    };
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();

    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
    });

    let wrong = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("wrong"),
        false,
    );
    assert!(matches!(wrong, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    let unknown = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "nobody",
        "axiondb",
        Some("s3cret"),
        false,
    );
    assert!(matches!(unknown, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    let mut client = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("s3cret"),
        false,
    )
    .unwrap();
    client
        .query("CREATE TABLE secured (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap();
    let inserted = client
        .query("INSERT INTO secured VALUES (1, 'authenticated');")
        .unwrap();
    assert!(inserted.error.is_none());
    let rows = client.query("SELECT body FROM secured WHERE id = 1;").unwrap();
    assert_eq!(
        rows.rows,
        vec![vec![Some("authenticated".to_string())]]
    );
    client.close().unwrap();
    accept.join().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_extended_query_protocol() {
    let dir = temp_dir("extended");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "ext_db").unwrap()));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut client =
        PgClient::connect(TcpStream::connect(addr).unwrap(), "postgres", "axiondb", false)
            .unwrap();
    assert!(client
        .query("CREATE TABLE ext_t (id INT PRIMARY KEY, name TEXT);")
        .unwrap()
        .error
        .is_none());

    let inserted = client
        .query_extended(
            "INSERT INTO ext_t VALUES ($1, $2);",
            &[Some("1"), Some("alice")],
        )
        .unwrap();
    assert!(inserted.error.is_none(), "error: {:?}", inserted.error);
    let inserted = client
        .query_extended("INSERT INTO ext_t VALUES ($1, $2);", &[Some("2"), None])
        .unwrap();
    assert!(inserted.error.is_none(), "error: {:?}", inserted.error);

    let queried = client
        .query_extended(
            "SELECT id, name FROM ext_t WHERE id >= $1 ORDER BY id ASC;",
            &[Some("1")],
        )
        .unwrap();
    assert!(queried.error.is_none(), "error: {:?}", queried.error);
    assert_eq!(queried.columns, vec!["id", "name"]);
    assert_eq!(
        queried.rows,
        vec![
            vec![Some("1".to_string()), Some("alice".to_string())],
            vec![Some("2".to_string()), None],
        ]
    );

    let updated = client
        .query_extended(
            "UPDATE ext_t SET name = $1 WHERE id = $2;",
            &[Some("bob"), Some("2")],
        )
        .unwrap();
    assert_eq!(updated.commands, vec!["UPDATE 1"]);
    let check = client
        .query_extended("SELECT name FROM ext_t WHERE id = $1;", &[Some("2")])
        .unwrap();
    assert_eq!(check.rows, vec![vec![Some("bob".to_string())]]);

    // Parameterized constraint error reports SQLSTATE and Sync recovers the session.
    let duplicate = client
        .query_extended(
            "INSERT INTO ext_t VALUES ($1, $2);",
            &[Some("1"), Some("dup")],
        )
        .unwrap();
    assert_eq!(duplicate.error.as_ref().unwrap().0, "23505");
    assert!(client
        .query_extended("SELECT id FROM ext_t WHERE id = $1;", &[Some("1")])
        .unwrap()
        .error
        .is_none());
    client.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_row_level_security_policies() {
    let dir = temp_dir("rls");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "rls_db").unwrap()));
    let config = PgServerConfig {
        auth: Some(
            PgAuthConfig::new()
                .with_user_role("admin", "pw", PgRole::Admin)
                .with_user_role("alice", "pw", PgRole::ReadWrite)
                .with_user_role("bob", "pw", PgRole::ReadWrite),
        ),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    }
    .with_row_policy("alice", "docs", "owner", Value::Text("alice".to_string()))
    .with_row_policy("bob", "docs", "owner", Value::Text("bob".to_string()));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
    });

    let mut admin = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT NOT NULL, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query(
            "INSERT INTO docs VALUES
                (1, 'alice', 'a1'), (2, 'bob', 'b1'), (3, 'alice', 'a2');",
        )
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let mut alice = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    let rows = alice
        .query("SELECT id, owner, body FROM docs ORDER BY id ASC;")
        .unwrap();
    assert!(rows.error.is_none());
    assert_eq!(
        rows.rows,
        vec![
            vec![
                Some("1".to_string()),
                Some("alice".to_string()),
                Some("a1".to_string())
            ],
            vec![
                Some("3".to_string()),
                Some("alice".to_string()),
                Some("a2".to_string())
            ],
        ]
    );

    let denied = alice
        .query("INSERT INTO docs VALUES (4, 'bob', 'bad');")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let own_insert = alice
        .query("INSERT INTO docs VALUES (5, 'alice', 'a3');")
        .unwrap();
    assert!(own_insert.error.is_none(), "error: {:?}", own_insert.error);

    let update_other = alice
        .query("UPDATE docs SET body = 'hacked' WHERE id = 2;")
        .unwrap();
    assert_eq!(update_other.commands, vec!["UPDATE 0"]);
    let update_owner = alice
        .query("UPDATE docs SET owner = 'bob' WHERE id = 1;")
        .unwrap();
    assert_eq!(update_owner.error.as_ref().unwrap().0, "42501");
    let delete_other = alice
        .query("DELETE FROM docs WHERE id = 2;")
        .unwrap();
    assert_eq!(delete_other.commands, vec!["DELETE 0"]);
    let delete_own = alice
        .query("DELETE FROM docs WHERE id = 3;")
        .unwrap();
    assert_eq!(delete_own.commands, vec!["DELETE 1"]);
    alice.close().unwrap();

    let mut bob = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "bob",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    let bob_rows = bob
        .query("SELECT id, body FROM docs ORDER BY id ASC;")
        .unwrap();
    assert_eq!(
        bob_rows.rows,
        vec![vec![Some("2".to_string()), Some("b1".to_string())]]
    );
    bob.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_audit_log_records_simple_extended_and_denials() {
    let dir = temp_dir("audit");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "audit_db").unwrap()));
    let config = PgServerConfig {
        auth: Some(
            PgAuthConfig::new()
                .with_user_role("admin", "pw", PgRole::Admin)
                .with_user_role("reader", "pw", PgRole::ReadOnly),
        ),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    };
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
    });

    let mut admin = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE audit_t (id INT PRIMARY KEY, v INT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    let ins = admin
        .query_extended("INSERT INTO audit_t VALUES ($1, $2);", &[Some("1"), Some("7")])
        .unwrap();
    assert!(ins.error.is_none());
    let dup = admin
        .query("INSERT INTO audit_t VALUES (1, 8);")
        .unwrap();
    assert_eq!(dup.error.as_ref().unwrap().0, "23505");
    admin.close().unwrap();

    let mut reader = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    let select = reader.query("SELECT v FROM audit_t;").unwrap();
    assert!(select.error.is_none());
    let denied = reader
        .query("DELETE FROM audit_t WHERE id = 1;")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    reader.close().unwrap();
    accept.join().unwrap();

    let entries = server.audit_log().entries();
    assert_eq!(entries.len(), 5);
    assert!(entries.iter().map(|e| e.seq).eq(1..=5));
    assert_eq!(entries[0].user, "admin");
    assert_eq!(entries[0].role, "admin");
    assert!(entries[0].sql.contains("CREATE TABLE audit_t"));
    assert!(entries[0].success);
    assert!(entries[1].sql.contains("INSERT INTO audit_t VALUES (1, 7);"));
    assert!(entries[1].success);
    assert!(!entries[2].success);
    assert!(entries[2].detail.contains("23505"));
    assert_eq!(entries[3].user, "reader");
    assert_eq!(entries[3].role, "read_only");
    assert!(entries[3].success);
    assert!(!entries[4].success);
    assert!(entries[4].detail.starts_with("42501:"));
    let jsonl = server.audit_log().to_jsonl();
    assert_eq!(jsonl.lines().count(), 5);
    assert!(jsonl.contains("\"user\":\"reader\""));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_structured_metrics() {
    let dir = temp_dir("metrics");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "metrics_db").unwrap()));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut client =
        PgClient::connect(TcpStream::connect(addr).unwrap(), "postgres", "axiondb", true).unwrap();
    assert!(client
        .query("CREATE TABLE metrics_t (id INT PRIMARY KEY, v INT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(client
        .query("INSERT INTO metrics_t VALUES (1, 10);")
        .unwrap()
        .error
        .is_none());
    let rows = client.query("SELECT * FROM missing_table;").unwrap();
    assert!(rows.error.is_some());
    client.close().unwrap();
    accept.join().unwrap();

    let metrics = server.metrics();
    assert_eq!(metrics.get("pgwire_queries_total", &[]), 3);
    assert_eq!(metrics.get("pgwire_query_errors_total", &[]), 1);
    assert!(metrics.get("group_commit_batches_total", &[]) >= 1);
    assert_eq!(metrics.get("group_commit_jobs_total", &[]), 3);

    let json = metrics.to_json();
    assert!(json.starts_with("{\"metrics\":["));
    assert!(json.contains("\"name\":\"pgwire_queries_total\""));
    assert!(json.contains("\"kind\":\"counter\""));
    assert!(json.contains("\"value\":3"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_rbac_roles_tcp() {
    let dir = temp_dir("rbac");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "rbac_db").unwrap()));
    let auth = PgAuthConfig::new()
        .with_user_role("admin", "pw", PgRole::Admin)
        .with_user_role("writer", "pw", PgRole::ReadWrite)
        .with_user_role("reader", "pw", PgRole::ReadOnly);
    let config = PgServerConfig {
        auth: Some(auth),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    };
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..3 {
            srv.accept_one().unwrap();
        }
    });

    // Admin creates schema and seeds a row.
    let mut admin = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE rbac (id INT PRIMARY KEY, v TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO rbac VALUES (1, 'seed');")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    // Read/write user can SELECT and DML, but DDL is denied with SQLSTATE 42501.
    let mut writer = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    assert!(writer
        .query("INSERT INTO rbac VALUES (2, 'writer');")
        .unwrap()
        .error
        .is_none());
    assert!(writer.query("SELECT v FROM rbac WHERE id = 2;").unwrap().error.is_none());
    let denied = writer.query("CREATE TABLE blocked (id INT PRIMARY KEY);").unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    writer.close().unwrap();

    // Read-only user can SELECT, but writes and mixed multi-statement queries are denied.
    let mut reader = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    let rows = reader.query("SELECT v FROM rbac WHERE id = 1;").unwrap();
    assert!(rows.error.is_none());
    assert_eq!(rows.rows, vec![vec![Some("seed".to_string())]]);
    let denied = reader
        .query("INSERT INTO rbac VALUES (3, 'reader');")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let denied = reader
        .query("SELECT 1; DELETE FROM rbac WHERE id = 1;")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    // Session remains usable after denial.
    assert!(reader.query("SELECT v FROM rbac WHERE id = 2;").unwrap().error.is_none());
    reader.close().unwrap();

    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pgwire_tls_and_scram_tcp() {
    let cert_pem = include_bytes!("fixtures/server_cert.pem");
    let key_pem = include_bytes!("fixtures/server_key.pem");
    let ca_pem = include_bytes!("fixtures/ca_cert.pem");
    let dir = temp_dir("tls");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "tls_db").unwrap()));
    let config = PgServerConfig {
        auth: Some(PgAuthConfig::new().with_user("alice", "s3cret")),
        tls: Some(load_tls_config(cert_pem, key_pem).unwrap()),
        require_tls: true,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    };
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();

    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
        srv.accept_one().unwrap();
    });

    // Plaintext startup is rejected when TLS is required.
    let plain = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("s3cret"),
        false,
    );
    assert!(matches!(plain, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    // Requesting SSL negotiation without a TLS wrapper produces a clear error on an SSL server.
    let unwrapped = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("s3cret"),
        true,
    );
    assert!(matches!(unwrapped, Err(ref e) if e.kind() == io::ErrorKind::InvalidData));

    let client_config = load_client_tls_config(ca_pem).unwrap();
    let mut client = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("s3cret"),
        client_config,
        "localhost",
    )
    .unwrap();
    let result = client
        .query("SELECT version();")
        .unwrap();
    assert!(result.error.is_none());
    let created = client
        .query("CREATE TABLE tls_rows (id INT PRIMARY KEY, note TEXT NOT NULL);")
        .unwrap();
    assert!(created.error.is_none());
    let inserted = client
        .query("INSERT INTO tls_rows VALUES (7, 'encrypted');")
        .unwrap();
    assert!(inserted.error.is_none());
    let rows = client
        .query("SELECT note FROM tls_rows WHERE id = 7;")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Some("encrypted".to_string())]]);
    client.close().unwrap();
    accept.join().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}
