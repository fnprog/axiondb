#![cfg(feature = "cluster")]

use std::fs;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axion::{ShardedClusterNodeServeConfig, ShardedPgConfig, ShardedSqlServer};
use axion_pgwire::{PgAuthConfig, PgClient, PgRole, PgServerConfig};
use axion_schema::Value;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);
        let dir = std::env::temp_dir().join(format!(
            "axion_sharded_pgwire_{}_{}_{}",
            tag,
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn dirs(base: &TempDir, shards: usize) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let shard_dirs: Vec<PathBuf> = (0..shards)
        .map(|idx| {
            let dir = base.0.join(format!("shard-{idx}"));
            fs::create_dir_all(&dir).unwrap();
            dir
        })
        .collect();
    let coord = base.0.join("coordinator");
    fs::create_dir_all(&coord).unwrap();
    (shard_dirs, vec![coord])
}

fn pg_config() -> PgServerConfig {
    let mut pg = PgServerConfig::default();
    pg.auth = Some(
        PgAuthConfig::new()
            .with_user_role("admin", "admin-pw", PgRole::Admin)
            .with_user_role("app", "app-pw", PgRole::ReadWrite)
            .with_user_role("ro", "ro-pw", PgRole::ReadOnly)
            .with_user_role("rls", "rls-pw", PgRole::ReadWrite),
    );
    pg.with_row_policy("rls", "items", "id", Value::Int(1))
}

fn start_pg(
    shard_dirs: &[PathBuf],
    coord_dirs: &[PathBuf],
    config: PgServerConfig,
) -> ShardedSqlServer {
    let shutdown = Arc::new(AtomicBool::new(false));
    ShardedSqlServer::bind_node_disk(
        shard_dirs,
        coord_dirs,
        ShardedClusterNodeServeConfig {
            http: None,
            pg: Some(ShardedPgConfig {
                pg_addr: "127.0.0.1:0".to_string(),
                pg_config: config,
                max_sql_bytes: Some(64 * 1024),
            }),
            control: None,
            shard_replicas: Vec::new(),
            shard_replica_token: None,
            shard_replica_tls: None,
            shutdown_grace: Duration::from_secs(2),
        },
        shutdown,
    )
    .unwrap()
}

fn connect(addr: std::net::SocketAddr, user: &str, password: &str) -> PgClient<TcpStream> {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    PgClient::connect_with_password(stream, user, "axiondb", Some(password), false).unwrap()
}

#[test]
fn sharded_pgwire_simple_extended_params_transactions_errors_and_persistence() {
    let dir = TempDir::new("e2e");
    let (shards, coords) = dirs(&dir, 3);
    let mut server = start_pg(&shards, &coords, pg_config());
    let addr = server.local_pg_addr().unwrap();
    assert!(server.is_ready());

    // Wrong password rejected; unknown role/auth works through SCRAM.
    let bad = TcpStream::connect(addr).unwrap();
    assert!(PgClient::connect_with_password(bad, "app", "axiondb", Some("wrong"), false).is_err());

    let mut admin = connect(addr, "admin", "admin-pw");
    let ddl = admin
        .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")
        .unwrap();
    assert!(ddl.error.is_none(), "{:?}", ddl.error);
    let mut client = connect(addr, "app", "app-pw");

    // Extended query protocol with positional parameters.
    for id in 1..=24_i64 {
        let out = client
            .query_extended(
                "INSERT INTO items VALUES ($1, $2, $3)",
                &[
                    Some(&id.to_string()),
                    Some(&format!("item-{id}")),
                    Some(&(id * 10).to_string()),
                ],
            )
            .unwrap();
        assert!(out.error.is_none(), "insert {id}: {:?}", out.error);
    }
    let point = client
        .query_extended(
            "SELECT name, qty FROM items WHERE id = $1",
            &[Some("7")],
        )
        .unwrap();
    assert_eq!(point.error, None);
    assert_eq!(point.rows, vec![vec![Some("item-7".into()), Some("70".into())]]);

    let count = client.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(count.rows, vec![vec![Some("24".into())]]);

    // Unsupported SQL maps to SQLSTATE 0A000; read-only role denies writes with 42501.
    let join = client
        .query("SELECT * FROM items JOIN items AS b ON items.id = b.id")
        .unwrap();
    assert_eq!(join.error.as_ref().unwrap().0, "0A000");
    let mut ro = connect(addr, "ro", "ro-pw");
    let denied = ro
        .query("INSERT INTO items VALUES (100, 'no', 1)")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let allowed = ro.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(allowed.rows, vec![vec![Some("24".into())]]);

    // RLS/tenant policies fail closed in sharded PGWire.
    let mut rls = connect(addr, "rls", "rls-pw");
    let rls_denied = rls.query("SELECT id FROM items WHERE id = 1").unwrap();
    assert_eq!(rls_denied.error.as_ref().unwrap().0, "42501");
    assert!(rls_denied.error.as_ref().unwrap().1.contains("row-level"));

    // Explicit transaction buffered and aborted; ROLLBACK leaves no rows.
    client.query("BEGIN").unwrap();
    let tag = client.query("INSERT INTO items VALUES (50, 'rollback', 1)").unwrap();
    assert!(tag.error.is_none());
    let rb = client.query("ROLLBACK").unwrap();
    assert_eq!(rb.commands, vec!["ROLLBACK"]);
    assert_eq!(
        client
            .query("SELECT COUNT(*) FROM items WHERE id = 50")
            .unwrap()
            .rows,
        vec![vec![Some("0".into())]]
    );

    // Aborted transaction requires ROLLBACK and ignores further statements (25P02).
    client.query("BEGIN").unwrap();
    let dup = client
        .query("INSERT INTO items VALUES (1, 'dup', 1)")
        .unwrap();
    // Duplicate is detected at COMMIT (buffered); force an immediate error via unsupported txn statement.
    assert!(dup.error.is_none());
    let bad_ddl = client
        .query("SELECT * FROM items JOIN items AS b ON items.id = b.id")
        .unwrap();
    assert_eq!(bad_ddl.error.as_ref().unwrap().0, "0A000");
    let ignored = client.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(ignored.error.as_ref().unwrap().0, "25P02");
    let rb = client.query("ROLLBACK").unwrap();
    assert_eq!(rb.commands, vec!["ROLLBACK"]);

    // Cross-shard explicit transaction commits atomically via 2PC; rows span shards.
    client.query("BEGIN").unwrap();
    for id in 100..=130_i64 {
        let out = client
            .query_extended(
                "INSERT INTO items VALUES ($1, $2, $3)",
                &[Some(&id.to_string()), Some("txn"), Some("5")],
            )
            .unwrap();
        assert!(out.error.is_none(), "{out:?}");
    }
    let commit = client.query("COMMIT").unwrap();
    assert_eq!(commit.error, None);
    assert_eq!(commit.commands, vec!["COMMIT"]);
    let total = client.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(total.rows, vec![vec![Some("55".into())]]);

    // Graceful stop rejects new connections and checkpoints state; restart persists rows.
    server.stop().unwrap();
    assert!(TcpStream::connect(addr).is_err());
    let mut server2 = start_pg(&shards, &coords, pg_config());
    let addr2 = server2.local_pg_addr().unwrap();
    let mut client2 = connect(addr2, "app", "app-pw");
    let persisted = client2.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(persisted.rows, vec![vec![Some("55".into())]]);
    let p = client2
        .query("SELECT name FROM items WHERE id = 120")
        .unwrap();
    assert_eq!(p.rows, vec![vec![Some("txn".into())]]);
    server2.stop().unwrap();
}

#[test]
fn sharded_pgwire_copy_to_and_from_text_csv_and_transactions() {
    let dir = TempDir::new("copy");
    let (shards, coords) = dirs(&dir, 3);
    let mut server = start_pg(&shards, &coords, pg_config());
    let addr = server.local_pg_addr().unwrap();
    let mut admin = connect(addr, "admin", "admin-pw");
    assert!(admin
        .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")
        .unwrap()
        .error
        .is_none());
    let mut app = connect(addr, "app", "app-pw");

    let copy_in = app
        .copy_in(
            "COPY items FROM STDIN WITH (FORMAT text);",
            b"1\talpha\t10\n2\tbeta\t20\n3\tgamma\t30\n",
        )
        .unwrap();
    assert!(copy_in.error.is_none(), "{:?}", copy_in.error);
    assert_eq!(copy_in.rows, 3);
    assert_eq!(copy_in.command.as_deref(), Some("COPY 3"));

    let out = app.copy_out("COPY items TO STDOUT WITH (FORMAT text);").unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.command.as_deref(), Some("COPY 3"));
    let text = String::from_utf8(out.data.clone()).unwrap();
    assert_eq!(text, "1\talpha\t10\n2\tbeta\t20\n3\tgamma\t30\n");

    let csv = app
        .copy_out("COPY (SELECT id, name FROM items ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true);")
        .unwrap();
    assert!(csv.error.is_none(), "{:?}", csv.error);
    assert_eq!(
        String::from_utf8(csv.data.clone()).unwrap(),
        "id,name\n1,alpha\n2,beta\n3,gamma\n"
    );

    // COPY FROM inside an explicit transaction participates in buffered commit/rollback.
    assert!(app.query("BEGIN").unwrap().error.is_none());
    let txn_in = app
        .copy_in("COPY items FROM STDIN;", b"4\ttxn-rollback\t40\n")
        .unwrap();
    assert!(txn_in.error.is_none(), "{:?}", txn_in.error);
    assert_eq!(txn_in.rows, 1);
    assert_eq!(app.query("ROLLBACK").unwrap().commands, vec!["ROLLBACK"]);
    let after_rb = app.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(after_rb.rows, vec![vec![Some("3".into())]]);

    assert!(app.query("BEGIN").unwrap().error.is_none());
    let txn_in = app
        .copy_in("COPY items FROM STDIN;", b"5\ttxn-commit\t50\n")
        .unwrap();
    assert!(txn_in.error.is_none(), "{:?}", txn_in.error);
    assert_eq!(app.query("COMMIT").unwrap().commands, vec!["COMMIT"]);
    let committed = app
        .query("SELECT name, qty FROM items WHERE id = 5")
        .unwrap();
    assert_eq!(
        committed.rows,
        vec![vec![Some("txn-commit".into()), Some("50".into())]]
    );

    // Read-only sessions may COPY TO but not COPY FROM.
    let mut ro = connect(addr, "ro", "ro-pw");
    assert!(ro.copy_out("COPY items TO STDOUT;").unwrap().error.is_none());
    let denied = ro
        .copy_in("COPY items FROM STDIN;", b"9\tdenied\t90\n")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");

    server.stop().unwrap();
}

#[test]
fn sharded_pgwire_ddl_only_transactions_commit_rollback_and_atomicity() {
    let dir = TempDir::new("ddl_txn");
    let (shards, coords) = dirs(&dir, 3);
    let mut server = start_pg(&shards, &coords, pg_config());
    let addr = server.local_pg_addr().unwrap();
    let mut admin = connect(addr, "admin", "admin-pw");

    // Rollback discards buffered CREATE TABLE without touching shards.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE discarded (id INT PRIMARY KEY)")
        .unwrap()
        .error
        .is_none());
    assert_eq!(admin.query("ROLLBACK").unwrap().commands, vec!["ROLLBACK"]);
    let absent = admin.query("SELECT * FROM discarded").unwrap();
    assert_eq!(absent.error.as_ref().unwrap().0, "42P01");

    // Multiple DDL statements commit atomically across all shards.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE t1 (id INT PRIMARY KEY, name TEXT)")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("CREATE TABLE t2 (id INT PRIMARY KEY, qty INT)")
        .unwrap()
        .error
        .is_none());
    let commit = admin.query("COMMIT").unwrap();
    assert_eq!(commit.error, None);
    assert_eq!(commit.commands, vec!["COMMIT"]);
    assert!(admin
        .query("INSERT INTO t1 VALUES (1, 'a'), (2, 'b')")
        .unwrap()
        .error
        .is_none());
    let count = admin.query("SELECT COUNT(*) FROM t1").unwrap();
    assert_eq!(count.rows, vec![vec![Some("2".into())]]);

    // Rollback discards buffered DROP TABLE.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("DROP TABLE t1")
        .unwrap()
        .error
        .is_none());
    assert_eq!(admin.query("ROLLBACK").unwrap().commands, vec!["ROLLBACK"]);
    let still_there = admin.query("SELECT COUNT(*) FROM t1").unwrap();
    assert_eq!(still_there.rows, vec![vec![Some("2".into())]]);

    // A failure in a later DDL statement rolls back the entire transaction.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE atomic_first (id INT PRIMARY KEY)")
        .unwrap()
        .error
        .is_none());
    let bad = admin
        .query("CREATE TABLE t1 (id INT PRIMARY KEY)")
        .unwrap();
    assert_eq!(bad.error, None);
    let failed_commit = admin.query("COMMIT").unwrap();
    assert!(failed_commit.error.is_some(), "{failed_commit:?}");
    let rolled_back = admin.query("SELECT * FROM atomic_first").unwrap();
    assert_eq!(rolled_back.error.as_ref().unwrap().0, "42P01");

    // Savepoint rollback drops a buffered CREATE TABLE.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin.query("SAVEPOINT s").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE dropped_by_sp (id INT PRIMARY KEY)")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("ROLLBACK TO SAVEPOINT s")
        .unwrap()
        .error
        .is_none());
    assert_eq!(admin.query("COMMIT").unwrap().commands, vec!["COMMIT"]);
    let gone = admin.query("SELECT * FROM dropped_by_sp").unwrap();
    assert_eq!(gone.error.as_ref().unwrap().0, "42P01");

    // Mixing buffered DDL with DML is rejected fail-closed.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE mixed (id INT PRIMARY KEY)")
        .unwrap()
        .error
        .is_none());
    let mix = admin
        .query("INSERT INTO mixed VALUES (1)")
        .unwrap();
    assert_eq!(mix.error.as_ref().unwrap().0, "0A000");
    assert_eq!(admin.query("ROLLBACK").unwrap().commands, vec!["ROLLBACK"]);
    let mixed_absent = admin.query("SELECT * FROM mixed").unwrap();
    assert_eq!(mixed_absent.error.as_ref().unwrap().0, "42P01");

    // Reads cannot observe pending transactional DDL before COMMIT.
    assert!(admin.query("BEGIN").unwrap().error.is_none());
    assert!(admin
        .query("CREATE TABLE pending_read (id INT PRIMARY KEY)")
        .unwrap()
        .error
        .is_none());
    let read = admin.query("SELECT * FROM pending_read").unwrap();
    assert_eq!(read.error.as_ref().unwrap().0, "0A000");
    assert_eq!(admin.query("ROLLBACK").unwrap().commands, vec!["ROLLBACK"]);
    let pending_absent = admin.query("SELECT * FROM pending_read").unwrap();
    assert_eq!(pending_absent.error.as_ref().unwrap().0, "42P01");

    server.stop().unwrap();
}
