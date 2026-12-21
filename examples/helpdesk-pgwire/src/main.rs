use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{PgClient, PgServer};
use axion_schema::TableEngine;
use helpdesk_pgwire::{helpdesk_config, HELP_DESK_SCHEMA, SEED_SQL};

fn main() {
    let dir = std::env::temp_dir().join(format!("axion_helpdesk_demo_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "helpdesk_demo").unwrap()));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, helpdesk_config()).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..2 {
            srv.accept_one().unwrap();
        }
    });
    let mut admin = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        Some("admin-pw"),
        false,
    )
    .unwrap();
    admin.query(HELP_DESK_SCHEMA).unwrap();
    admin.query(SEED_SQL).unwrap();
    admin.close().unwrap();

    let mut alice = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("alice-pw"),
        false,
    )
    .unwrap();
    let rows = alice.query("SELECT id, subject FROM tickets;").unwrap();
    println!("alice sees: {:?}", rows.rows);
    alice.close().unwrap();
    accept.join().unwrap();
    println!("audit entries: {}", server.audit_log().entries().len());
    let _ = std::fs::remove_dir_all(&dir);
}
