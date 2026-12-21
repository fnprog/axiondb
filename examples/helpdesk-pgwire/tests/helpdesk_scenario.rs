use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{PgClient, PgServer};
use axion_schema::TableEngine;
use helpdesk_pgwire::{helpdesk_config, HELP_DESK_SCHEMA, SEED_SQL};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axion_helpdesk_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn helpdesk_multi_tenant_pgwire_rls_rbac_extended_and_audit() {
    let dir = temp_dir("scenario");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "helpdesk_db").unwrap(),
    ));
    let server =
        Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, helpdesk_config()).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..3 {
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
    assert!(admin.query(HELP_DESK_SCHEMA).unwrap().error.is_none());
    assert!(admin.query(SEED_SQL).unwrap().error.is_none());
    admin.close().unwrap();

    let mut alice = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("alice-pw"),
        false,
    )
    .unwrap();
    let visible = alice
        .query("SELECT id, owner, subject FROM tickets ORDER BY id;")
        .unwrap();
    assert_eq!(visible.rows.len(), 1);
    assert_eq!(visible.rows[0][0].as_deref(), Some("1"));

    // Extended query protocol with bound parameters inserts own ticket.
    let inserted = alice
        .query_extended(
            "INSERT INTO tickets VALUES ($1, $2, $3, $4);",
            &[Some("3"), Some("alice"), Some("Printer offline"), Some("open")],
        )
        .unwrap();
    assert!(inserted.error.is_none(), "error: {:?}", inserted.error);
    // Cross-tenant insert is rejected by RLS.
    let cross = alice
        .query("INSERT INTO tickets VALUES (4, 'bob', 'Forged', 'open');")
        .unwrap();
    assert_eq!(cross.error.as_ref().unwrap().0, "42501");
    // Updating another tenant's ticket matches zero rows; own update works.
    let other_update = alice
        .query("UPDATE tickets SET status = 'closed' WHERE id = 2;")
        .unwrap();
    assert_eq!(other_update.commands, vec!["UPDATE 0"]);
    let own_update = alice
        .query("UPDATE tickets SET status = 'closed' WHERE id = 3;")
        .unwrap();
    assert_eq!(own_update.commands, vec!["UPDATE 1"]);
    alice.close().unwrap();

    let mut bob = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "bob",
        "axiondb",
        Some("bob-pw"),
        false,
    )
    .unwrap();
    let bob_rows = bob.query("SELECT id, subject FROM tickets;").unwrap();
    assert_eq!(bob_rows.rows.len(), 1);
    assert_eq!(bob_rows.rows[0][0].as_deref(), Some("2"));
    let denied = bob
        .query("UPDATE tickets SET status = 'closed' WHERE id = 2;")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    bob.close().unwrap();
    accept.join().unwrap();

    // Admin sees all tickets and audit log captured both success and denials.
    let entries = server.audit_log().entries();
    assert!(entries.iter().any(|e| e.user == "alice" && e.success));
    assert!(entries
        .iter()
        .any(|e| e.user == "alice" && !e.success && e.detail.contains("42501")));
    assert!(entries.iter().any(|e| e.user == "bob" && !e.success));
    let jsonl = server.audit_log().to_jsonl();
    assert!(jsonl.lines().count() >= 8);
    let _ = std::fs::remove_dir_all(&dir);
}
