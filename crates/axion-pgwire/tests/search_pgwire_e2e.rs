use std::collections::BTreeMap;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{PgAuthConfig, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::{TableEngine, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_search_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn connect(addr: std::net::SocketAddr, user: &str, password: Option<&str>) -> PgClient<TcpStream> {
    PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        user,
        "axiondb",
        password,
        false,
    )
    .unwrap()
}

#[test]
fn search_sql_flows_through_pgwire_simple_and_extended() {
    let dir = temp_dir("flow");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "search_pg").unwrap(),
    ));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut client = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(client
        .query(
            "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, embedding TEXT, lang TEXT);
             INSERT INTO docs VALUES
                (1, 'quick brown walrus', '[1.0, 0.0]', 'en'),
                (2, 'walrus walrus walrus', '[0.0, 1.0]', 'fr'),
                (3, 'slow turtle', '[0.9, 0.1]', 'en');"
        )
        .unwrap()
        .error
        .is_none());

    let created = client
        .query("CREATE SEARCH INDEX docs_idx ON docs TEXT body VECTOR embedding METADATA lang;")
        .unwrap();
    assert!(created.error.is_none(), "error: {:?}", created.error);
    assert_eq!(created.commands, vec!["CREATE SEARCH INDEX"]);

    let text = client
        .query("SEARCH docs_idx TEXT 'walrus' LIMIT 5;")
        .unwrap();
    assert!(text.error.is_none(), "error: {:?}", text.error);
    assert_eq!(
        text.columns,
        vec!["id", "score", "vector_score", "text_score", "text"]
    );
    assert_eq!(text.rows.len(), 2);
    assert_eq!(text.rows[0][0].as_deref(), Some("2"));
    assert_eq!(text.rows[0][4].as_deref(), Some("walrus walrus walrus"));
    assert_eq!(text.rows[1][0].as_deref(), Some("1"));
    assert_eq!(text.rows[0][2], None);

    let filtered = client
        .query("SEARCH docs_idx TEXT 'walrus' FILTER lang = 'en' LIMIT 5;")
        .unwrap();
    assert!(filtered.error.is_none(), "error: {:?}", filtered.error);
    assert_eq!(filtered.rows.len(), 1);
    assert_eq!(filtered.rows[0][0].as_deref(), Some("1"));

    let vector = client
        .query("SEARCH docs_idx VECTOR '[1.0, 0.0]' FILTER lang != 'fr' LIMIT 1;")
        .unwrap();
    assert!(vector.error.is_none(), "error: {:?}", vector.error);
    assert_eq!(vector.rows.len(), 1);
    assert_eq!(vector.rows[0][0].as_deref(), Some("1"));
    assert_eq!(vector.rows[0][3], None);

    let hybrid = client
        .query("SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]' HYBRID RRF LIMIT 2;")
        .unwrap();
    assert!(hybrid.error.is_none(), "error: {:?}", hybrid.error);
    assert_eq!(hybrid.rows.len(), 2);
    assert_eq!(hybrid.rows[0][0].as_deref(), Some("1"));

    // Extended protocol path also recognizes SEARCH as row-returning.
    let extended = client
        .query_extended("SEARCH docs_idx TEXT 'turtle' LIMIT 5;", &[])
        .unwrap();
    assert!(extended.error.is_none(), "error: {:?}", extended.error);
    assert_eq!(extended.rows.len(), 1);
    assert_eq!(extended.rows[0][0].as_deref(), Some("3"));

    let show = client.query("SHOW SEARCH INDEXES;").unwrap();
    assert!(show.error.is_none(), "error: {:?}", show.error);
    assert_eq!(
        show.columns,
        vec!["index_name", "table_name", "documents", "metric"]
    );
    assert_eq!(
        show.rows,
        vec![vec![
            Some("docs_idx".to_string()),
            Some("docs".to_string()),
            Some("3".to_string()),
            Some("cosine".to_string()),
        ]]
    );

    // Refresh after a table write.
    assert!(client
        .query("INSERT INTO docs VALUES (4, 'brand new turtle', '[0.0, 1.0]', 'de');")
        .unwrap()
        .error
        .is_none());
    let before = client
        .query("SEARCH docs_idx TEXT 'brand' LIMIT 5;")
        .unwrap();
    assert!(before.error.is_none());
    assert!(before.rows.is_empty());
    let refreshed = client.query("SEARCH REFRESH docs_idx;").unwrap();
    assert!(refreshed.error.is_none(), "error: {:?}", refreshed.error);
    assert_eq!(refreshed.commands, vec!["SEARCH REFRESH"]);
    let after = client
        .query("SEARCH docs_idx TEXT 'brand' LIMIT 5;")
        .unwrap();
    assert!(after.error.is_none());
    assert_eq!(after.rows.len(), 1);
    assert_eq!(after.rows[0][0].as_deref(), Some("4"));

    // Errors surface as PG errors and the session remains usable.
    let missing = client.query("SEARCH missing TEXT 'walrus';").unwrap();
    let (state, message) = missing.error.unwrap();
    assert_eq!(state, "42704");
    assert!(message.contains("does not exist"), "{message}");
    let bad = client
        .query("CREATE SEARCH INDEX bad ON docs TEXT nope;")
        .unwrap();
    assert!(bad.error.is_some());
    let bad_query = client.query("SEARCH docs_idx LIMIT 5;").unwrap();
    assert!(bad_query.error.is_some());
    assert!(client
        .query("SELECT COUNT(*) AS n FROM docs;")
        .unwrap()
        .error
        .is_none());

    let dropped = client.query("DROP SEARCH INDEX docs_idx;").unwrap();
    assert!(dropped.error.is_none(), "error: {:?}", dropped.error);
    assert_eq!(dropped.commands, vec!["DROP SEARCH INDEX"]);
    let gone = client.query("SEARCH docs_idx TEXT 'walrus';").unwrap();
    assert_eq!(gone.error.unwrap().0, "42704");

    client.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn search_sql_respects_pgwire_rbac_and_rls() {
    let dir = temp_dir("rbac_rls");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "search_rls").unwrap(),
    ));
    let config = PgServerConfig {
        auth: Some(
            PgAuthConfig::new()
                .with_user_role("admin", "pw", PgRole::Admin)
                .with_user_role("writer", "pw", PgRole::ReadWrite)
                .with_user_role("reader", "pw", PgRole::ReadOnly)
                .with_user_role("alice", "pw", PgRole::ReadOnly)
                .with_user_role("bob", "pw", PgRole::ReadOnly),
        ),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..Default::default()
    }
    .with_row_policy("alice", "docs", "owner", Value::Text("alice".into()))
    .with_row_policy("bob", "docs", "owner", Value::Text("bob".into()));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..6 {
            srv.accept_one().unwrap();
        }
    });

    let mut admin = connect(addr, "admin", Some("pw"));
    assert!(admin
        .query(
            "CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT, body TEXT, embedding TEXT);
             INSERT INTO docs VALUES
                (1, 'alice', 'shared walrus one', '[1.0, 0.0]'),
                (2, 'bob', 'shared walrus two', '[1.0, 0.0]'),
                (3, 'alice', 'alice secret walrus', '[0.9, 0.1]');"
        )
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("CREATE SEARCH INDEX idx ON docs TEXT body VECTOR embedding METADATA owner;")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let mut writer = connect(addr, "writer", Some("pw"));
    let denied = writer
        .query("CREATE SEARCH INDEX blocked ON docs TEXT body;")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let allowed_query = writer.query("SEARCH idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(
        allowed_query.error.is_none(),
        "error: {:?}",
        allowed_query.error
    );
    assert_eq!(allowed_query.rows.len(), 3);
    assert!(writer.query("SEARCH REFRESH idx;").unwrap().error.is_none());
    writer.close().unwrap();

    let mut reader = connect(addr, "reader", Some("pw"));
    let search = reader.query("SEARCH idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(search.error.is_none(), "error: {:?}", search.error);
    assert_eq!(search.rows.len(), 3);
    assert!(reader
        .query("SHOW SEARCH INDEXES;")
        .unwrap()
        .error
        .is_none());
    let denied = reader.query("SEARCH REFRESH idx;").unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    reader.close().unwrap();

    let mut alice = connect(addr, "alice", Some("pw"));
    let alice_hits = alice.query("SEARCH idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(alice_hits.error.is_none(), "error: {:?}", alice_hits.error);
    let alice_ids: Vec<&str> = alice_hits
        .rows
        .iter()
        .map(|row| row[0].as_deref().unwrap())
        .collect();
    assert_eq!(alice_ids.len(), 2);
    assert!(alice_ids.contains(&"1") && alice_ids.contains(&"3"));
    let alice_filtered = alice
        .query("SEARCH idx VECTOR '[1.0, 0.0]' LIMIT 5;")
        .unwrap();
    assert!(alice_filtered.error.is_none());
    assert!(alice_filtered.rows.iter().all(|row| {
        let id = row[0].as_deref().unwrap();
        id == "1" || id == "3"
    }));
    // RLS-filtered hits should still be filled up to LIMIT, not truncated early.
    assert_eq!(alice_filtered.rows.len(), 2);
    alice.close().unwrap();

    let mut bob = connect(addr, "bob", Some("pw"));
    let bob_hits = bob.query("SEARCH idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(bob_hits.error.is_none(), "error: {:?}", bob_hits.error);
    assert_eq!(bob_hits.rows.len(), 1);
    assert_eq!(bob_hits.rows[0][0].as_deref(), Some("2"));
    bob.close().unwrap();

    let mut admin2 = connect(addr, "admin", Some("pw"));
    let all_hits = admin2.query("SEARCH idx TEXT 'walrus' LIMIT 5;").unwrap();
    assert!(all_hits.error.is_none());
    assert_eq!(all_hits.rows.len(), 3);
    admin2.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn search_sql_participates_in_transactions_and_aborted_state() {
    let dir = temp_dir("txn");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "search_txn").unwrap(),
    ));
    let server = Arc::new(PgServer::bind("127.0.0.1:0", engine).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut client = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(client
        .query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT); INSERT INTO docs VALUES (1, 'walrus');")
        .unwrap()
        .error
        .is_none());
    assert!(client.query("BEGIN;").unwrap().error.is_none());
    let created = client
        .query("CREATE SEARCH INDEX rolled_back ON docs TEXT body;")
        .unwrap();
    assert!(created.error.is_none(), "error: {:?}", created.error);
    assert!(client
        .query("SEARCH rolled_back TEXT 'walrus';")
        .unwrap()
        .error
        .is_none());
    assert_eq!(client.query("ROLLBACK;").unwrap().commands, vec!["ROLLBACK"]);
    assert_eq!(
        client.query("SEARCH rolled_back TEXT 'walrus';").unwrap().error.unwrap().0,
        "42704"
    );

    assert!(client.query("BEGIN;").unwrap().error.is_none());
    let bad = client
        .query("CREATE SEARCH INDEX broken ON missing TEXT body;")
        .unwrap();
    assert!(bad.error.is_some());
    let aborted = client.query("SEARCH rolled_back TEXT 'walrus';").unwrap();
    assert_eq!(aborted.error.unwrap().0, "25P02");
    assert_eq!(client.query("ROLLBACK;").unwrap().commands, vec!["ROLLBACK"]);

    assert!(client.query("BEGIN;").unwrap().error.is_none());
    assert!(client
        .query("CREATE SEARCH INDEX kept ON docs TEXT body;")
        .unwrap()
        .error
        .is_none());
    assert_eq!(client.query("COMMIT;").unwrap().commands, vec!["COMMIT"]);
    let kept = client.query("SEARCH kept TEXT 'walrus';").unwrap();
    assert!(kept.error.is_none(), "error: {:?}", kept.error);
    assert_eq!(kept.rows.len(), 1);
    client.close().unwrap();
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
