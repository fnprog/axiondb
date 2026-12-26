use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_api_key_session_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn revoked_api_key_blocks_existing_session_queries() {
    let dir = temp_dir("revoke");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let mut table = TableEngine::open(&mut env, "revoke_db").unwrap();
    table
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    let config = PgServerConfig::default();
    let created = config
        .api_keys
        .create(
            ApiKeySpec::new("reader", PgRole::ReadOnly)
                .with_id("rd")
                .with_tables(["items"]),
        )
        .unwrap();
    let server = Arc::new(
        PgServer::bind_with_config("127.0.0.1:0", Arc::new(Mutex::new(table)), config).unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &created.api_key,
        false,
    )
    .unwrap();
    assert!(client
        .query("SELECT id FROM items;")
        .unwrap()
        .error
        .is_none());

    assert!(server.api_keys().revoke("rd"));
    let denied = client.query("SELECT id FROM items;").unwrap();
    let (state, message) = denied.error.expect("revoked key must deny query");
    assert_eq!(state, "42501");
    assert!(message.contains("revoked"), "{message}");
    client.close().unwrap();
    accept.join().unwrap();
}
