use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{serve_stream, PgClient};
use axion_schema::TableEngine;

#[derive(Default)]
struct PipeInner {
    buf: VecDeque<u8>,
    closed: bool,
}

#[derive(Clone, Default)]
struct PipeEnd {
    inner: Arc<(Mutex<PipeInner>, Condvar)>,
}

impl PipeEnd {
    fn write_bytes(&self, data: &[u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        if g.closed {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "pipe closed"));
        }
        g.buf.extend(data);
        cv.notify_all();
        Ok(data.len())
    }

    fn read_bytes(&self, out: &mut [u8]) -> io::Result<usize> {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        while g.buf.is_empty() && !g.closed {
            g = cv.wait(g).unwrap();
        }
        if g.buf.is_empty() {
            return Ok(0);
        }
        let n = out.len().min(g.buf.len());
        for slot in out.iter_mut().take(n) {
            *slot = g.buf.pop_front().unwrap();
        }
        Ok(n)
    }

    fn close(&self) {
        let (lock, cv) = &*self.inner;
        let mut g = lock.lock().unwrap();
        g.closed = true;
        cv.notify_all();
    }
}

struct DuplexStream {
    rx: PipeEnd,
    tx: PipeEnd,
}

impl Drop for DuplexStream {
    fn drop(&mut self) {
        self.tx.close();
    }
}

impl Read for DuplexStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.rx.read_bytes(buf)
    }
}

impl Write for DuplexStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.tx.write_bytes(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn duplex_pair() -> (DuplexStream, DuplexStream) {
    let a_to_b = PipeEnd::default();
    let b_to_a = PipeEnd::default();
    (
        DuplexStream {
            rx: b_to_a.clone(),
            tx: a_to_b.clone(),
        },
        DuplexStream {
            rx: a_to_b,
            tx: b_to_a,
        },
    )
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_session_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_two_clients(
    env: &mut OsEnv,
    prefix: &str,
) -> (
    PgClient<DuplexStream>,
    PgClient<DuplexStream>,
    thread::JoinHandle<()>,
    thread::JoinHandle<()>,
) {
    let engine = Arc::new(Mutex::new(TableEngine::open(env, prefix).unwrap()));
    let (c1_io, s1_io) = duplex_pair();
    let (c2_io, s2_io) = duplex_pair();
    let e1 = Arc::clone(&engine);
    let e2 = Arc::clone(&engine);
    let h1 = thread::spawn(move || serve_stream(s1_io, &e1).unwrap());
    let h2 = thread::spawn(move || serve_stream(s2_io, &e2).unwrap());
    let c1 = PgClient::connect(c1_io, "postgres", "axiondb", true).unwrap();
    let c2 = PgClient::connect(c2_io, "postgres", "axiondb", true).unwrap();
    (c1, c2, h1, h2)
}

fn int_column(client: &mut PgClient<DuplexStream>, sql: &str) -> Vec<Option<String>> {
    let out = client.query(sql).unwrap();
    assert!(out.error.is_none(), "{sql}: {:?}", out.error);
    out.rows
        .into_iter()
        .map(|row| row.into_iter().next().unwrap())
        .collect()
}

#[test]
fn pgwire_concurrent_sessions_have_independent_transactions_and_savepoints() {
    let dir = temp_dir("indep");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let (mut c1, mut c2, h1, h2) = start_two_clients(&mut env, "pg_session_indep");
    assert!(c1
        .query("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);")
        .unwrap()
        .error
        .is_none());

    assert_eq!(c1.query("BEGIN;").unwrap().commands, vec!["BEGIN"]);
    assert_eq!(c2.query("BEGIN;").unwrap().commands, vec!["BEGIN"]);
    assert!(c1
        .query("INSERT INTO accounts VALUES (1, 100); SAVEPOINT a; INSERT INTO accounts VALUES (2, 200); ROLLBACK TO SAVEPOINT a; INSERT INTO accounts VALUES (3, 300);")
        .unwrap()
        .error
        .is_none());
    assert!(c2
        .query("INSERT INTO accounts VALUES (4, 400); SAVEPOINT a; INSERT INTO accounts VALUES (5, 500);")
        .unwrap()
        .error
        .is_none());

    assert_eq!(
        int_column(&mut c1, "SELECT id FROM accounts ORDER BY id;"),
        vec![Some("1".to_string()), Some("3".to_string())]
    );
    assert_eq!(
        int_column(&mut c2, "SELECT id FROM accounts ORDER BY id;"),
        vec![
            Some("4".to_string()),
            Some("5".to_string())
        ]
    );
    assert!(c1
        .query("SELECT id FROM accounts ORDER BY id;")
        .unwrap()
        .rows
        .len()
        == 2);

    // A failure aborts only its own transaction.
    let dup = c1
        .query("INSERT INTO accounts VALUES (1, 999);")
        .unwrap();
    assert_eq!(dup.error.as_ref().unwrap().0, "23505");
    let aborted = c1.query("SELECT COUNT(*) FROM accounts;").unwrap();
    assert_eq!(aborted.error.as_ref().unwrap().0, "25P02");
    assert!(c2
        .query("INSERT INTO accounts VALUES (6, 600);")
        .unwrap()
        .error
        .is_none());

    assert_eq!(c2.query("COMMIT;").unwrap().commands, vec!["COMMIT"]);
    assert_eq!(c1.query("ROLLBACK;").unwrap().commands, vec!["ROLLBACK"]);
    assert_eq!(
        int_column(&mut c1, "SELECT id FROM accounts ORDER BY id;"),
        vec![
            Some("4".to_string()),
            Some("5".to_string()),
            Some("6".to_string())
        ]
    );

    // Savepoints are per-session and do not interleave with another session.
    assert!(c1.query("BEGIN; INSERT INTO accounts VALUES (7, 700);").unwrap().error.is_none());
    assert!(c2.query("BEGIN; INSERT INTO accounts VALUES (8, 800);").unwrap().error.is_none());
    assert!(c2.query("ROLLBACK;").unwrap().error.is_none());
    assert_eq!(c1.query("COMMIT;").unwrap().commands, vec!["COMMIT"]);
    assert_eq!(
        int_column(&mut c1, "SELECT id FROM accounts ORDER BY id;"),
        vec![
            Some("4".to_string()),
            Some("5".to_string()),
            Some("6".to_string()),
            Some("7".to_string())
        ]
    );

    c1.close().unwrap();
    c2.close().unwrap();
    h1.join().unwrap();
    h2.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pgwire_isolation_levels_and_conflict_errors() {
    let dir = temp_dir("iso");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let (mut c1, mut c2, h1, h2) = start_two_clients(&mut env, "pg_session_iso");
    assert!(c1
        .query("CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL); INSERT INTO items VALUES (1, 10);")
        .unwrap()
        .error
        .is_none());

    // READ COMMITTED sees a commit made between statements.
    assert!(c1.query("BEGIN ISOLATION LEVEL READ COMMITTED;").unwrap().error.is_none());
    assert_eq!(
        int_column(&mut c1, "SELECT val FROM items WHERE id = 1;"),
        vec![Some("10".to_string())]
    );
    assert!(c2.query("UPDATE items SET val = 20 WHERE id = 1;").unwrap().error.is_none());
    assert_eq!(
        int_column(&mut c1, "SELECT val FROM items WHERE id = 1;"),
        vec![Some("20".to_string())]
    );
    assert_eq!(c1.query("COMMIT;").unwrap().commands, vec!["COMMIT"]);

    // REPEATABLE READ keeps its BEGIN snapshot and reports write conflicts as 40001.
    let begin = c1
        .query("START TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        .unwrap();
    assert!(begin.error.is_none());
    assert_eq!(begin.commands, vec!["START TRANSACTION"]);
    let shown = c1.query("SHOW TRANSACTION ISOLATION LEVEL;").unwrap();
    assert_eq!(shown.rows, vec![vec![Some("repeatable read".to_string())]]);
    assert_eq!(
        int_column(&mut c1, "SELECT val FROM items WHERE id = 1;"),
        vec![Some("20".to_string())]
    );
    assert!(c2.query("UPDATE items SET val = 40 WHERE id = 1;").unwrap().error.is_none());
    assert_eq!(
        int_column(&mut c1, "SELECT val FROM items WHERE id = 1;"),
        vec![Some("20".to_string())]
    );
    assert!(c1.query("UPDATE items SET val = 50 WHERE id = 1;").unwrap().error.is_none());
    let conflict = c1.query("COMMIT;").unwrap();
    let (code, message) = conflict.error.unwrap();
    assert_eq!(code, "40001");
    assert!(message.contains("serialize") || message.contains("concurrent"));
    assert_eq!(
        int_column(&mut c2, "SELECT val FROM items WHERE id = 1;"),
        vec![Some("40".to_string())]
    );
    assert_eq!(c1.query("ROLLBACK;").unwrap().commands, vec!["ROLLBACK"]);

    // SET TRANSACTION and SERIALIZABLE syntax.
    assert!(c1.query("BEGIN;").unwrap().error.is_none());
    assert!(c1
        .query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
        .unwrap()
        .error
        .is_none());
    let shown = c1.query("SHOW TRANSACTION ISOLATION LEVEL;").unwrap();
    assert_eq!(shown.rows, vec![vec![Some("serializable".to_string())]]);
    assert!(c1.query("SELECT val FROM items WHERE id = 1;").unwrap().error.is_none());
    let late = c1
        .query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        .unwrap();
    assert_eq!(late.error.as_ref().unwrap().0, "25001");
    assert_eq!(c1.query("ROLLBACK;").unwrap().commands, vec!["ROLLBACK"]);

    c1.close().unwrap();
    c2.close().unwrap();
    h1.join().unwrap();
    h2.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pgwire_session_search_and_ddl_isolation() {
    let dir = temp_dir("search");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let (mut c1, mut c2, h1, h2) = start_two_clients(&mut env, "pg_session_search");
    assert!(c1
        .query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL); INSERT INTO docs VALUES (1, 'walrus');")
        .unwrap()
        .error
        .is_none());

    assert!(c1.query("BEGIN;").unwrap().error.is_none());
    assert!(c2.query("BEGIN;").unwrap().error.is_none());
    let created = c2
        .query("CREATE SEARCH INDEX rolled_back ON docs TEXT body;")
        .unwrap();
    assert!(created.error.is_none(), "error: {:?}", created.error);
    let unseen = c1.query("SEARCH rolled_back TEXT 'walrus';").unwrap();
    assert_eq!(unseen.error.as_ref().unwrap().0, "42704");
    assert!(c1.query("ROLLBACK;").unwrap().error.is_none());
    assert!(c2.query("COMMIT;").unwrap().error.is_none());
    let seen = c1.query("SEARCH rolled_back TEXT 'walrus';").unwrap();
    assert!(seen.error.is_none(), "error: {:?}", seen.error);
    assert_eq!(seen.rows.len(), 1);

    assert!(c1.query("BEGIN;").unwrap().error.is_none());
    assert!(c2
        .query("CREATE SEARCH INDEX dropped ON docs TEXT body;")
        .unwrap()
        .error
        .is_none());
    // Session 2's autocommit index is visible to session 1 (READ COMMITTED).
    let seen2 = c1.query("SEARCH dropped TEXT 'walrus';").unwrap();
    assert!(seen2.error.is_none(), "error: {:?}", seen2.error);
    assert_eq!(seen2.rows.len(), 1);
    assert!(c1.query("ROLLBACK;").unwrap().error.is_none());

    c1.close().unwrap();
    c2.close().unwrap();
    h1.join().unwrap();
    h2.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
